-- =============================================================================
-- PostgreSQL Initialization Script for Apple Services Analytics Lab
-- =============================================================================
-- This script creates tables to store processed results from Spark and Flink jobs

-- Connect to analytics database
\c analytics;

-- =============================================================================
-- MUSIC LISTENING PATTERNS TABLES
-- =============================================================================

-- Daily listening patterns per user
CREATE TABLE IF NOT EXISTS music_listening_patterns (
    user_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    total_plays BIGINT,
    total_listening_minutes DECIMAL(10,2),
    unique_songs_played INT,
    unique_artists_played INT,
    skip_rate DECIMAL(5,2),
    completion_rate DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, date)
);

-- Top songs by plays
CREATE TABLE IF NOT EXISTS top_songs (
    song_id VARCHAR(50) NOT NULL,
    song_name VARCHAR(255),
    artist_name VARCHAR(255),
    total_plays BIGINT,
    unique_listeners INT,
    avg_completion_rate DECIMAL(5,2),
    date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (song_id, date)
);

-- Peak listening hours
CREATE TABLE IF NOT EXISTS peak_listening_hours (
    hour_of_day INT NOT NULL,
    date DATE NOT NULL,
    total_plays BIGINT,
    unique_users INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hour_of_day, date)
);

-- =============================================================================
-- APP STORE ANALYTICS TABLES
-- =============================================================================

-- Daily app download trends
CREATE TABLE IF NOT EXISTS app_download_trends (
    app_id VARCHAR(50) NOT NULL,
    app_name VARCHAR(255),
    category VARCHAR(100),
    date DATE NOT NULL,
    total_downloads BIGINT,
    total_updates BIGINT,
    unique_users INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, date)
);

-- App ratings and reviews
CREATE TABLE IF NOT EXISTS app_ratings (
    app_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    avg_rating DECIMAL(3,2),
    total_ratings INT,
    total_reviews INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, date)
);

-- In-app purchase analytics
CREATE TABLE IF NOT EXISTS iap_analytics (
    app_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    total_transactions BIGINT,
    total_revenue DECIMAL(12,2),
    unique_buyers INT,
    avg_transaction_value DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (app_id, date)
);

-- =============================================================================
-- REAL-TIME RECOMMENDATIONS TABLES
-- =============================================================================

-- User-song affinity scores (for recommendations)
CREATE TABLE IF NOT EXISTS user_song_affinity (
    user_id VARCHAR(50) NOT NULL,
    song_id VARCHAR(50) NOT NULL,
    affinity_score DECIMAL(5,2),
    play_count INT,
    last_played_at TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, song_id)
);

-- User preferences by genre
CREATE TABLE IF NOT EXISTS user_genre_preferences (
    user_id VARCHAR(50) NOT NULL,
    genre VARCHAR(100) NOT NULL,
    preference_score DECIMAL(5,2),
    play_count INT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, genre)
);

-- =============================================================================
-- SUBSCRIPTION HEALTH MONITORING TABLES
-- =============================================================================

-- User engagement metrics
CREATE TABLE IF NOT EXISTS user_engagement_metrics (
    user_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    days_active INT,
    total_sessions INT,
    avg_session_duration_minutes DECIMAL(10,2),
    engagement_score DECIMAL(5,2),
    churn_risk_score DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, date)
);

-- Churn risk alerts
CREATE TABLE IF NOT EXISTS churn_risk_alerts (
    alert_id SERIAL PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    risk_score DECIMAL(5,2),
    risk_factors TEXT,
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) DEFAULT 'open'
);

-- =============================================================================
-- ICLOUD STORAGE TABLES
-- =============================================================================

-- Daily storage usage per user
CREATE TABLE IF NOT EXISTS icloud_storage_usage (
    user_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    total_storage_gb DECIMAL(12,2),
    photos_gb DECIMAL(12,2),
    videos_gb DECIMAL(12,2),
    documents_gb DECIMAL(12,2),
    backups_gb DECIMAL(12,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, date)
);

-- =============================================================================
-- COMPLEX EVENT PROCESSING TABLES
-- =============================================================================

-- Power users (active across multiple services)
CREATE TABLE IF NOT EXISTS power_users (
    user_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    music_activity_score DECIMAL(5,2),
    appstore_activity_score DECIMAL(5,2),
    icloud_activity_score DECIMAL(5,2),
    combined_score DECIMAL(5,2),
    user_tier VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, date)
);

-- Cross-service usage patterns
CREATE TABLE IF NOT EXISTS cross_service_patterns (
    pattern_id SERIAL PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    services_used TEXT[],
    pattern_type VARCHAR(100),
    frequency INT,
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- FRAUD DETECTION TABLES
-- =============================================================================

-- Suspicious transactions
CREATE TABLE IF NOT EXISTS suspicious_transactions (
    transaction_id VARCHAR(100) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    app_id VARCHAR(50),
    amount DECIMAL(10,2),
    fraud_score DECIMAL(5,2),
    fraud_indicators TEXT[],
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) DEFAULT 'pending_review'
);

-- Fraud patterns
CREATE TABLE IF NOT EXISTS fraud_patterns (
    pattern_id SERIAL PRIMARY KEY,
    pattern_name VARCHAR(100),
    pattern_description TEXT,
    occurrences INT,
    last_detected TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- INDEXES FOR PERFORMANCE
-- =============================================================================

-- Music patterns indexes
CREATE INDEX idx_music_patterns_date ON music_listening_patterns(date);
CREATE INDEX idx_top_songs_date ON top_songs(date);

-- App store indexes
CREATE INDEX idx_app_downloads_date ON app_download_trends(date);
CREATE INDEX idx_app_ratings_date ON app_ratings(date);

-- Recommendations indexes
CREATE INDEX idx_user_affinity_updated ON user_song_affinity(updated_at);
CREATE INDEX idx_user_genre_prefs_updated ON user_genre_preferences(updated_at);

-- Engagement indexes
CREATE INDEX idx_engagement_date ON user_engagement_metrics(date);
CREATE INDEX idx_churn_alerts_status ON churn_risk_alerts(status);

-- Fraud detection indexes
CREATE INDEX idx_suspicious_transactions_status ON suspicious_transactions(status);
CREATE INDEX idx_suspicious_transactions_detected ON suspicious_transactions(detected_at);

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO applelab;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO applelab;

-- Print completion message
\echo '✅ Database schema initialized successfully!'
\echo '📊 Created tables for:'
\echo '   - Music Listening Patterns'
\echo '   - App Store Analytics'
\echo '   - Real-Time Recommendations'
\echo '   - Subscription Health Monitoring'
\echo '   - iCloud Storage'
\echo '   - Complex Event Processing'
\echo '   - Fraud Detection'
