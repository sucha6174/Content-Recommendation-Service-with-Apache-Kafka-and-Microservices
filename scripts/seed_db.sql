-- =============================================================================
-- Database Schema & Seed Script for Real-Time Content Recommendation Service
-- Mounted into PostgreSQL at /docker-entrypoint-initdb.d/seed_db.sql
-- Safe and idempotent: uses IF NOT EXISTS and ON CONFLICT DO NOTHING.
-- =============================================================================

CREATE TABLE IF NOT EXISTS users (
    user_id     TEXT PRIMARY KEY,
    preferences JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS items (
    item_id     TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    categories  TEXT[] NOT NULL,
    features    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT PRIMARY KEY,
    user_id      TEXT NOT NULL,
    item_id      TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for fast category overlap queries (&&) and JSONB lookups
CREATE INDEX IF NOT EXISTS idx_items_categories_gin
    ON items USING GIN (categories);

CREATE INDEX IF NOT EXISTS idx_items_features_gin
    ON items USING GIN (features);

CREATE INDEX IF NOT EXISTS idx_users_preferences_gin
    ON users USING GIN (preferences);

CREATE INDEX IF NOT EXISTS idx_processed_events_user_id
    ON processed_events (user_id);

-- =============================================================================
-- Seed Users (12 fictional users across varied interests + 1 cold-start user)
-- =============================================================================
INSERT INTO users (user_id, preferences) VALUES
    ('user_001', '{"technology": 5, "science": 3}'::jsonb),
    ('user_002', '{"sports": 6, "lifestyle": 2}'::jsonb),
    ('user_003', '{"entertainment": 4, "lifestyle": 3}'::jsonb),
    ('user_004', '{"business": 5, "technology": 4}'::jsonb),
    ('user_005', '{"science": 6, "technology": 2}'::jsonb),
    ('user_006', '{"lifestyle": 5, "entertainment": 2}'::jsonb),
    ('user_007', '{"business": 4, "sports": 3}'::jsonb),
    ('user_008', '{"technology": 3, "entertainment": 3, "science": 2}'::jsonb),
    ('user_009', '{"sports": 4, "science": 2}'::jsonb),
    ('user_010', '{"business": 3, "lifestyle": 4}'::jsonb),
    ('user_011', '{"entertainment": 5, "technology": 2}'::jsonb),
    ('user_012', '{}'::jsonb)
ON CONFLICT (user_id) DO NOTHING;

-- =============================================================================
-- Seed Items (25 fictional multi-category items across 6 core categories)
-- Categories: technology, sports, entertainment, science, business, lifestyle
-- =============================================================================
INSERT INTO items (item_id, title, categories, features) VALUES
    ('item_001', 'Building Resilient Event-Driven Systems',        ARRAY['technology', 'business'],          '{"content_type": "article", "read_time_min": 8,  "difficulty": "intermediate"}'::jsonb),
    ('item_002', 'Distributed Consensus Explained Simply',         ARRAY['technology', 'science'],           '{"content_type": "article", "read_time_min": 10, "difficulty": "advanced"}'::jsonb),
    ('item_003', 'Modern Python Async Patterns for APIs',          ARRAY['technology'],                      '{"content_type": "tutorial", "read_time_min": 7, "difficulty": "intermediate"}'::jsonb),
    ('item_004', 'AI Chips and the Future of Data Centers',        ARRAY['technology', 'business', 'science'],'{"content_type": "report",  "read_time_min": 12, "difficulty": "intermediate"}'::jsonb),
    ('item_005', 'Deep Space Telescopes Uncover Exoplanet Clouds', ARRAY['science'],                         '{"content_type": "news",    "read_time_min": 5,  "difficulty": "beginner"}'::jsonb),
    ('item_006', 'CRISPR Breakthroughs in Rare Disease Research',  ARRAY['science', 'lifestyle'],            '{"content_type": "article", "read_time_min": 9,  "difficulty": "intermediate"}'::jsonb),
    ('item_007', 'Battery Chemistry Advances Driving Clean Grids', ARRAY['science', 'technology'],           '{"content_type": "article", "read_time_min": 8,  "difficulty": "intermediate"}'::jsonb),
    ('item_008', 'Ocean Currents and Global Climate Modeling',     ARRAY['science'],                         '{"content_type": "video",   "duration_min": 14,  "difficulty": "beginner"}'::jsonb),
    ('item_009', 'Analytics Revolution in Championship Football',  ARRAY['sports', 'technology'],            '{"content_type": "article", "read_time_min": 6,  "difficulty": "beginner"}'::jsonb),
    ('item_010', 'Marathon Training Blueprint for Busy Runners',   ARRAY['sports', 'lifestyle'],             '{"content_type": "guide",   "read_time_min": 7,  "difficulty": "beginner"}'::jsonb),
    ('item_011', 'Tactical Breakdown of High-Press Basketball',    ARRAY['sports'],                          '{"content_type": "video",   "duration_min": 11,  "difficulty": "intermediate"}'::jsonb),
    ('item_012', 'Sports Sponsorship Economics in the Streaming Era', ARRAY['sports', 'business'],           '{"content_type": "article", "read_time_min": 8,  "difficulty": "intermediate"}'::jsonb),
    ('item_013', 'Inside Indie Cinema Festival Award Winners',     ARRAY['entertainment'],                   '{"content_type": "review",  "read_time_min": 6,  "difficulty": "beginner"}'::jsonb),
    ('item_014', 'How Game Engines Transform Virtual Production',  ARRAY['entertainment', 'technology'],     '{"content_type": "video",   "duration_min": 16,  "difficulty": "intermediate"}'::jsonb),
    ('item_015', 'Rise of Global Music Tours and Live Revenue',    ARRAY['entertainment', 'business'],       '{"content_type": "article", "read_time_min": 7,  "difficulty": "beginner"}'::jsonb),
    ('item_016', 'Top Sci-Fi Series Blending Real Physics',        ARRAY['entertainment', 'science'],        '{"content_type": "listicle","read_time_min": 5,  "difficulty": "beginner"}'::jsonb),
    ('item_017', 'Unit Economics Playbook for SaaS Startups',      ARRAY['business'],                        '{"content_type": "guide",   "read_time_min": 11, "difficulty": "intermediate"}'::jsonb),
    ('item_018', 'Supply Chain Forecasting with Real-Time Data',   ARRAY['business', 'technology'],          '{"content_type": "case_study","read_time_min": 9,"difficulty": "advanced"}'::jsonb),
    ('item_019', 'Designing Remote Work Policies That Last',       ARRAY['business', 'lifestyle'],           '{"content_type": "article", "read_time_min": 6,  "difficulty": "beginner"}'::jsonb),
    ('item_020', 'Macro Trends Shaping Venture Capital Funding',   ARRAY['business'],                        '{"content_type": "report",  "read_time_min": 10, "difficulty": "intermediate"}'::jsonb),
    ('item_021', 'Evidence-Based Habits for Better Sleep Quality', ARRAY['lifestyle', 'science'],            '{"content_type": "guide",   "read_time_min": 6,  "difficulty": "beginner"}'::jsonb),
    ('item_022', 'Minimalist Home Office Ergonomics Guide',        ARRAY['lifestyle', 'technology'],         '{"content_type": "guide",   "read_time_min": 5,  "difficulty": "beginner"}'::jsonb),
    ('item_023', 'Slow Travel Destinations for Cultural Immersion',ARRAY['lifestyle', 'entertainment'],       '{"content_type": "article", "read_time_min": 8,  "difficulty": "beginner"}'::jsonb),
    ('item_024', 'Plant-Forward Meal Prep for Active Weekdays',    ARRAY['lifestyle', 'sports'],             '{"content_type": "guide",   "read_time_min": 6,  "difficulty": "beginner"}'::jsonb),
    ('item_025', 'Personal Finance Basics for First-Time Earners', ARRAY['lifestyle', 'business'],           '{"content_type": "guide",   "read_time_min": 7,  "difficulty": "beginner"}'::jsonb)
ON CONFLICT (item_id) DO NOTHING;
