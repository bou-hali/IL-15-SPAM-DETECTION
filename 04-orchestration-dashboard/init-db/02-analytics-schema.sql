
-- MODULE 04: ANALYTICS DATABASE
-- Real analytics schema for Spam Detection

\connect spam_metrics

CREATE TABLE IF NOT EXISTS analytics_predictions (
    message_id VARCHAR(100) PRIMARY KEY,
    source VARCHAR(100) NOT NULL,
    predicted_label VARCHAR(20) NOT NULL,
    spam_probability NUMERIC(6,5),
    ham_probability NUMERIC(6,5),
    predicted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    is_demo BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT valid_prediction_label
        CHECK (predicted_label IN ('spam', 'ham'))
);

CREATE TABLE IF NOT EXISTS analytics_model_metrics (
    id BIGSERIAL PRIMARY KEY,
    model_name VARCHAR(150) NOT NULL,
    model_version VARCHAR(50),
    precision_score NUMERIC(6,5),
    recall_score NUMERIC(6,5),
    f1_score NUMERIC(6,5),
    evaluated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    is_demo BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE OR REPLACE VIEW v_daily_spam_stats AS
SELECT
    DATE(predicted_at) AS prediction_date,
    COUNT(*) AS total_messages,
    COUNT(*) FILTER (WHERE predicted_label = 'spam') AS spam_count,
    COUNT(*) FILTER (WHERE predicted_label = 'ham') AS ham_count,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE predicted_label = 'spam')
        / NULLIF(COUNT(*), 0), 2
    ) AS spam_percentage
FROM analytics_predictions
GROUP BY DATE(predicted_at);

CREATE OR REPLACE VIEW v_source_spam_stats AS
SELECT
    source,
    COUNT(*) AS total_messages,
    COUNT(*) FILTER (WHERE predicted_label = 'spam') AS spam_count,
    COUNT(*) FILTER (WHERE predicted_label = 'ham') AS ham_count
FROM analytics_predictions
GROUP BY source;

CREATE TABLE IF NOT EXISTS analytics_suspicious_senders (
    sender VARCHAR(255) PRIMARY KEY,
    spam_count BIGINT NOT NULL DEFAULT 0,
    total_messages BIGINT NOT NULL DEFAULT 0,
    spam_percentage NUMERIC(6,2),
    last_detected_at TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE OR REPLACE VIEW v_latest_model_metrics AS
SELECT *
FROM analytics_model_metrics
ORDER BY evaluated_at DESC
LIMIT 1;
