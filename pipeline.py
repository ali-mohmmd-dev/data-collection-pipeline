import os
import csv
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import time
import psycopg2
from psycopg2.extras import execute_values
from newsapi import NewsApiClient
from dotenv import load_dotenv

load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('newsapi_pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def run_newsapi_pipeline():
    """
    Complete pipeline: Fetch -> Process -> Store -> Export
    Uses ONLY /v2/everything endpoint
    """
    
    # ============================================
    # 1. CONFIGURATION
    # ============================================
    API_KEY = os.getenv('NEWSAPI_KEY')
    if not API_KEY:
        logger.error("NEWSAPI_KEY not found in environment variables")
        return {"error": "NEWSAPI_KEY missing"}
    
    DB_CONFIG = {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': os.getenv('DB_PORT', '5432'),
        'database': os.getenv('DB_NAME', 'newsdb'),
        'user': os.getenv('DB_USER', 'postgres'),
        'password': os.getenv('DB_PASSWORD', '')
    }
    
    newsapi = NewsApiClient(api_key=API_KEY)
    
    # ============================================
    # 2. HELPER FUNCTIONS
    # ============================================
    
    def handle_missing(value: Any, default: str = 'Unknown') -> str:
        """Handle missing or null values consistently"""
        if value is None:
            return default
        if isinstance(value, str) and value.strip() == '':
            return default
        if isinstance(value, str) and value.lower() == 'null':
            return default
        return str(value).strip() if isinstance(value, str) else str(value)
    
    def truncate_description(description: str, max_length: int = 300) -> str:
        """Truncate description to specified length"""
        if not description:
            return ''
        
        description = str(description).strip()
        if len(description) <= max_length:
            return description
        
        truncated = description[:max_length]
        last_space = truncated.rfind(' ')
        if last_space > 0:
            truncated = truncated[:last_space]
        
        return truncated + '...'
    
    def calculate_word_count(text: str) -> int:
        """Calculate word count from text"""
        if not text:
            return 0
        return len(str(text).split())
    
    def process_article(article: Dict) -> Dict:
        """Process a single article and extract required fields"""
        # Handle source
        source = article.get('source', {})
        source_name = handle_missing(source.get('name'), 'Unknown Source')
        
        # Handle author
        author = handle_missing(article.get('author'), 'Unknown Author')
        
        # Handle published_at
        published_at = article.get('publishedAt')
        if published_at:
            try:
                dt = datetime.fromisoformat(published_at.replace('Z', '+00:00'))
                published_at = dt.strftime('%Y-%m-%d %H:%M:%S')
            except:
                published_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        else:
            published_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Handle description and word count
        description = handle_missing(article.get('description'), '')
        description_truncated = truncate_description(description)
        word_count = calculate_word_count(description)
        
        # Handle title
        title = handle_missing(article.get('title'), 'No Title')
        
        # Handle URL
        url = handle_missing(article.get('url'), '')
        
        return {
            'title': title,
            'source_name': source_name,
            'author': author,
            'published_at': published_at,
            'url': url,
            'description': description_truncated,
            'word_count': word_count
        }
    
    # ============================================
    # 3. FETCH ARTICLES (ONLY /v2/everything)
    # ============================================
    
    def fetch_articles() -> List[Dict]:
        """Fetch articles from /v2/everything endpoint"""
        all_articles = []
        page = 1
        max_articles = 100
        page_size = 100
        
        # Calculate date range (last 7 days)
        from_date = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')
        to_date = datetime.now().strftime('%Y-%m-%d')
        
        logger.info(f"Fetching articles about 'Artificial Intelligence' from {from_date} to {to_date}")
        
        while len(all_articles) < max_articles:
            try:
                # Calculate remaining needed
                remaining = max_articles - len(all_articles)
                current_page_size = min(page_size, remaining)
                
                logger.info(f"Fetching page {page} (need {remaining} more articles)...")
                
                # ONLY using /v2/everything endpoint
                response = newsapi.get_everything(
                    q='Artificial Intelligence',
                    from_param=from_date,
                    to=to_date,
                    language='en',
                    sort_by='publishedAt',
                    page=page,
                    page_size=current_page_size
                )
                
                # Extract data safely
                articles = response.get('articles', [])
                total_results = response.get('totalResults', 0)
                
                logger.info(f"Page {page}: Found {len(articles)} articles (Total available: {total_results})")
                
                if not articles:
                    logger.info("No more articles available")
                    break
                
                # Add to collection
                all_articles.extend(articles)
                logger.info(f"Total articles collected: {len(all_articles)}/{max_articles}")
                
                # Check if we've fetched all available
                if len(all_articles) >= total_results > 0:
                    logger.info("Fetched all available articles")
                    break
                
                # Check if this was the last page
                if len(articles) < current_page_size:
                    logger.info("Reached last page of results")
                    break
                
                page += 1
                time.sleep(0.5)
                
            except Exception as e:
                logger.error(f"Error fetching articles: {e}")
                break
        
        logger.info(f"Total articles fetched: {len(all_articles)}")
        return all_articles
    
    # ============================================
    # 4. STORE ARTICLES IN DATABASE
    # ============================================
    
    def store_articles(articles: List[Dict]) -> int:
        """Store articles in PostgreSQL with deduplication"""
        if not articles:
            logger.warning("No articles to store")
            return 0
        
        connection = None
        cursor = None
        inserted_count = 0
        
        try:
            connection = psycopg2.connect(**DB_CONFIG)
            cursor = connection.cursor()
            logger.info("Connected to database")
            
            # Process all articles
            processed_articles = [process_article(article) for article in articles]
            
            # Prepare data for bulk insert
            data = [
                (
                    article['title'],
                    article['source_name'],
                    article['author'],
                    article['published_at'],
                    article['url'],
                    article['description'],
                    article['word_count'],
                    datetime.now()
                )
                for article in processed_articles
            ]
            
            # Insert with ON CONFLICT for deduplication
            insert_query = """
                INSERT INTO articles (
                    title, source_name, author, published_at, 
                    url, description, word_count, collected_at
                ) VALUES %s
                ON CONFLICT (url) 
                DO UPDATE SET 
                    title = EXCLUDED.title,
                    source_name = EXCLUDED.source_name,
                    author = EXCLUDED.author,
                    published_at = EXCLUDED.published_at,
                    description = EXCLUDED.description,
                    word_count = EXCLUDED.word_count,
                    collected_at = CURRENT_TIMESTAMP
                WHERE articles.url = EXCLUDED.url
                RETURNING article_id
            """
            
            # Execute bulk insert
            execute_values(cursor, insert_query, data, page_size=100)
            
            # Get inserted IDs
            inserted_ids = [row[0] for row in cursor.fetchall()] if cursor.description else []
            inserted_count = len(inserted_ids)
            
            connection.commit()
            logger.info(f"Successfully stored {inserted_count} articles in database")
            
        except Exception as e:
            logger.error(f"Error storing articles: {e}")
            if connection:
                connection.rollback()
        finally:
            if cursor:
                cursor.close()
            if connection:
                connection.close()
        
        return inserted_count
    
    # ============================================
    # 5. EXPORT TO CSV
    # ============================================
    
    def export_to_csv() -> Optional[str]:
        """Export articles from database to CSV"""
        connection = None
        cursor = None
        filename = None
        
        try:
            connection = psycopg2.connect(**DB_CONFIG)
            cursor = connection.cursor()
            
            # Query all articles
            query = """
                SELECT 
                    article_id,
                    title,
                    source_name,
                    author,
                    TO_CHAR(published_at, 'YYYY-MM-DD HH24:MI:SS') as published_at,
                    url,
                    description,
                    word_count,
                    TO_CHAR(collected_at, 'YYYY-MM-DD HH24:MI:SS') as collected_at
                FROM articles
                ORDER BY published_at DESC
            """
            
            cursor.execute(query)
            rows = cursor.fetchall()
            
            if not rows:
                logger.warning("No data to export")
                return None
            
            # Generate filename with timestamp
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"articles_export_{timestamp}.csv"
            
            # Write to CSV
            with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.writer(csvfile)
                
                # Write header
                columns = [desc[0] for desc in cursor.description]
                writer.writerow(columns)
                
                # Write data
                writer.writerows(rows)
            
            logger.info(f"Successfully exported {len(rows)} articles to {filename}")
            return filename
            
        except Exception as e:
            logger.error(f"Error exporting to CSV: {e}")
            return None
        finally:
            if cursor:
                cursor.close()
            if connection:
                connection.close()
    
    # ============================================
    # 6. GET STATISTICS
    # ============================================
    
    def get_statistics() -> Dict:
        """Get database statistics"""
        connection = None
        cursor = None
        
        try:
            connection = psycopg2.connect(**DB_CONFIG)
            cursor = connection.cursor()
            
            query = """
                SELECT 
                    COUNT(*) as total_articles,
                    COUNT(DISTINCT source_name) as unique_sources,
                    AVG(word_count) as avg_word_count
                FROM articles
            """
            
            cursor.execute(query)
            row = cursor.fetchone()
            
            stats = {
                'total_articles': row[0] or 0,
                'unique_sources': row[1] or 0,
                'avg_word_count': round(row[2], 2) if row[2] else 0
            }
            
            return stats
            
        except Exception as e:
            logger.error(f"Error getting statistics: {e}")
            return {}
        finally:
            if cursor:
                cursor.close()
            if connection:
                connection.close()
    
    # ============================================
    #   EXECUTE PIPELINE
    # ============================================
    
    try:
        # Step 1: Fetch articles
        logger.info("=== STEP 1: Fetching articles from NewsAPI (/v2/everything) ===")
        articles = fetch_articles()
        
        if not articles:
            logger.warning("No articles fetched. Pipeline stopped.")
            return {"error": "No articles fetched"}
        
        # Step 2: Store articles
        logger.info("=== STEP 2: Storing articles in database ===")
        stored_count = store_articles(articles)
        
        # Step 3: Export to CSV
        logger.info("=== STEP 3: Exporting to CSV ===")
        export_file = export_to_csv()
        
        # Step 4: Get statistics
        logger.info("=== STEP 4: Getting statistics ===")
        stats = get_statistics()
        
        result = {
            "status": "success",
            "articles_fetched": len(articles),
            "articles_stored": stored_count,
            "export_file": export_file,
            "statistics": stats
        }
        
        logger.info("=" * 50)
        logger.info("PIPELINE COMPLETED SUCCESSFULLY!")
        logger.info(f"Articles fetched: {len(articles)}")
        logger.info(f"Articles stored: {stored_count}")
        logger.info(f"Export file: {export_file}")
        logger.info(f"Total in database: {stats.get('total_articles', 0)}")
        logger.info("=" * 50)
        
        return result
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        import traceback
        traceback.print_exc()
        return {"error": str(e)}


# ============================================
# 8. MAIN EXECUTION
# ============================================

if __name__ == "__main__":
    result = run_newsapi_pipeline()
    print("\n" + "=" * 60)
    print("PIPELINE EXECUTION SUMMARY")
    print("=" * 60)
    for key, value in result.items():
        print(f"{key}: {value}")
    print("=" * 60)