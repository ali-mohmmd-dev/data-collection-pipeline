-- Drop table if it exists
DROP TABLE IF EXISTS articles CASCADE;

-- Create articles table
CREATE TABLE articles (
    article_id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    source_name VARCHAR(255) NOT NULL,
    author VARCHAR(255),
    published_at TIMESTAMP NOT NULL,
    url VARCHAR(500) UNIQUE NOT NULL,
    description TEXT,
    word_count INTEGER,
    collected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT valid_word_count CHECK (word_count >= 0)
);

-- Create indexes for better query performance
CREATE INDEX idx_articles_published_at ON articles(published_at);
CREATE INDEX idx_articles_source_name ON articles(source_name);
CREATE INDEX idx_articles_url ON articles(url);

-- Create function to update timestamp
CREATE OR REPLACE FUNCTION update_collected_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.collected_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create trigger to automatically update collected_at on update
CREATE TRIGGER trigger_update_collected_at
BEFORE UPDATE ON articles
FOR EACH ROW
EXECUTE FUNCTION update_collected_at();

-- Comments for documentation
COMMENT ON TABLE articles IS 'Stores news articles fetched from NewsAPI';
COMMENT ON COLUMN articles.article_id IS 'Auto-generated unique identifier';
COMMENT ON COLUMN articles.title IS 'Article headline';
COMMENT ON COLUMN articles.source_name IS 'Name of the news source';
COMMENT ON COLUMN articles.author IS 'Article author (handles missing values)';
COMMENT ON COLUMN articles.published_at IS 'Publication date and time';
COMMENT ON COLUMN articles.url IS 'Article URL (used for deduplication)';
COMMENT ON COLUMN articles.description IS 'Article description (truncated to 300 chars)';
COMMENT ON COLUMN articles.word_count IS 'Word count calculated from description';
COMMENT ON COLUMN articles.collected_at IS 'Timestamp when record was inserted';