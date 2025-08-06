-- ClinicLead CRM Database Initialization
-- This script sets up the initial database schema and users

-- Create additional databases
CREATE DATABASE suitecrm;

-- Create application user with appropriate permissions
DO
$do$
BEGIN
   IF NOT EXISTS (
      SELECT FROM pg_catalog.pg_roles
      WHERE  rolname = 'cliniclead_app') THEN
      
      CREATE ROLE cliniclead_app LOGIN PASSWORD 'app_user_password';
   END IF;
END
$do$;

-- Grant permissions
GRANT CONNECT ON DATABASE cliniclead TO cliniclead_app;
GRANT CONNECT ON DATABASE suitecrm TO cliniclead_app;

-- Switch to cliniclead database
\c cliniclead;

-- Create extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";
CREATE EXTENSION IF NOT EXISTS "unaccent";
CREATE EXTENSION IF NOT EXISTS "postgis";

-- Grant schema permissions
GRANT USAGE ON SCHEMA public TO cliniclead_app;
GRANT CREATE ON SCHEMA public TO cliniclead_app;

-- Create core tables based on PRD schema
CREATE TABLE IF NOT EXISTS clinics (
    id           SERIAL PRIMARY KEY,
    npi          VARCHAR(20) UNIQUE,
    name         TEXT NOT NULL,
    address      TEXT,
    city         TEXT,
    state        CHAR(2),
    zip          VARCHAR(10),
    phone        VARCHAR(20),
    latitude     DOUBLE PRECISION,
    longitude    DOUBLE PRECISION,
    taxonomy     TEXT[],
    hbot_score   INTEGER DEFAULT 0 CHECK (hbot_score >= 0 AND hbot_score <= 100),
    source_ids   JSONB DEFAULT '{}',
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    updated_at   TIMESTAMPTZ DEFAULT NOW(),
    
    -- Indexes for performance
    CONSTRAINT valid_coordinates CHECK (
        (latitude IS NULL AND longitude IS NULL) OR 
        (latitude IS NOT NULL AND longitude IS NOT NULL AND 
         latitude >= -90 AND latitude <= 90 AND 
         longitude >= -180 AND longitude <= 180)
    )
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_clinics_npi ON clinics(npi);
CREATE INDEX IF NOT EXISTS idx_clinics_location ON clinics(state, city);
CREATE INDEX IF NOT EXISTS idx_clinics_hbot_score ON clinics(hbot_score DESC);
CREATE INDEX IF NOT EXISTS idx_clinics_created_at ON clinics(created_at);
CREATE INDEX IF NOT EXISTS idx_clinics_updated_at ON clinics(updated_at);
CREATE INDEX IF NOT EXISTS idx_clinics_name_gin ON clinics USING gin(name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_clinics_source_ids ON clinics USING gin(source_ids);

-- Create spatial index if PostGIS is available
CREATE INDEX IF NOT EXISTS idx_clinics_location_spatial ON clinics USING gist(ST_MakePoint(longitude, latitude));

-- ETL job tracking table
CREATE TABLE IF NOT EXISTS etl_jobs (
    id           SERIAL PRIMARY KEY,
    job_type     VARCHAR(50) NOT NULL,
    source       VARCHAR(100) NOT NULL,
    status       VARCHAR(20) NOT NULL DEFAULT 'pending',
    started_at   TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    records_processed INTEGER DEFAULT 0,
    records_success   INTEGER DEFAULT 0,
    records_failed    INTEGER DEFAULT 0,
    error_message TEXT,
    metadata     JSONB DEFAULT '{}',
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_etl_jobs_status ON etl_jobs(status);
CREATE INDEX IF NOT EXISTS idx_etl_jobs_source ON etl_jobs(source);
CREATE INDEX IF NOT EXISTS idx_etl_jobs_created_at ON etl_jobs(created_at);

-- Data source tracking table
CREATE TABLE IF NOT EXISTS data_sources (
    id           SERIAL PRIMARY KEY,
    name         VARCHAR(100) NOT NULL UNIQUE,
    source_type  VARCHAR(50) NOT NULL,
    endpoint_url TEXT,
    last_sync    TIMESTAMPTZ,
    sync_frequency INTERVAL,
    is_active    BOOLEAN DEFAULT true,
    config       JSONB DEFAULT '{}',
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    updated_at   TIMESTAMPTZ DEFAULT NOW()
);

-- Yelp reviews table (auxiliary data)
CREATE TABLE IF NOT EXISTS yelp_reviews (
    id          SERIAL PRIMARY KEY,
    clinic_id   INTEGER REFERENCES clinics(id) ON DELETE CASCADE,
    yelp_id     VARCHAR(50) NOT NULL,
    rating      INTEGER CHECK (rating >= 1 AND rating <= 5),
    review_text TEXT,
    review_date DATE,
    reviewer_name VARCHAR(255),
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_yelp_reviews_clinic_id ON yelp_reviews(clinic_id);
CREATE INDEX IF NOT EXISTS idx_yelp_reviews_rating ON yelp_reviews(rating);
CREATE INDEX IF NOT EXISTS idx_yelp_reviews_date ON yelp_reviews(review_date);

-- Google ratings table (auxiliary data)
CREATE TABLE IF NOT EXISTS google_ratings (
    id          SERIAL PRIMARY KEY,
    clinic_id   INTEGER REFERENCES clinics(id) ON DELETE CASCADE,
    place_id    VARCHAR(100) NOT NULL,
    rating      DECIMAL(2,1) CHECK (rating >= 1.0 AND rating <= 5.0),
    user_ratings_total INTEGER DEFAULT 0,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_google_ratings_clinic_id ON google_ratings(clinic_id);
CREATE INDEX IF NOT EXISTS idx_google_ratings_rating ON google_ratings(rating);

-- CRM sync log table
CREATE TABLE IF NOT EXISTS crm_sync_log (
    id          SERIAL PRIMARY KEY,
    clinic_id   INTEGER REFERENCES clinics(id) ON DELETE CASCADE,
    sync_type   VARCHAR(20) NOT NULL, -- 'create', 'update', 'skip'
    crm_id      VARCHAR(100), -- SuiteCRM record ID
    sync_status VARCHAR(20) NOT NULL DEFAULT 'pending', -- 'pending', 'success', 'failed'
    error_message TEXT,
    synced_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_crm_sync_log_clinic_id ON crm_sync_log(clinic_id);
CREATE INDEX IF NOT EXISTS idx_crm_sync_log_status ON crm_sync_log(sync_status);
CREATE INDEX IF NOT EXISTS idx_crm_sync_log_synced_at ON crm_sync_log(synced_at);

-- Update trigger for updated_at columns
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_clinics_updated_at BEFORE UPDATE ON clinics
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_data_sources_updated_at BEFORE UPDATE ON data_sources
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Grant permissions on all tables to application user
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO cliniclead_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO cliniclead_app;

-- Insert initial data sources based on PRD
INSERT INTO data_sources (name, source_type, endpoint_url, sync_frequency, config) VALUES
('NPPES NPI Registry', 'ftp_csv', 'https://download.cms.gov/nppes/NPI_Files.html', '7 days', '{"file_pattern": "npidata_pfile_*.csv"}'),
('CMS Physician Compare', 'https_csv', 'https://data.cms.gov/provider-data/dataset/mj5m-pzi6', '30 days', '{"format": "csv"}'),
('OpenStreetMap Healthcare', 'api_json', 'https://overpass-api.de/api/interpreter', '1 day', '{"query_type": "overpass", "amenity": "clinic"}'),
('Yelp Fusion API', 'api_json', 'https://api.yelp.com/v3/businesses/search', '1 day', '{"categories": "health,medical"}'),
('Google Places API', 'api_json', 'https://maps.googleapis.com/maps/api/place', '1 day', '{"types": "health,hospital"}'),
('UHMS HBOT Centers', 'manual_csv', null, '90 days', '{"manual_upload": true}'),
('SAMHSA FindTreatment', 'https_csv', 'https://findtreatment.gov/locator/listing', '30 days', '{"format": "csv"}'
ON CONFLICT (name) DO NOTHING;

-- Create a view for high HBOT score clinics (for dashboard)
CREATE OR REPLACE VIEW high_hbot_clinics AS
SELECT 
    id,
    npi,
    name,
    city,
    state,
    hbot_score,
    created_at,
    updated_at
FROM clinics 
WHERE hbot_score >= 70
ORDER BY hbot_score DESC, created_at DESC;

-- Grant view permissions
GRANT SELECT ON high_hbot_clinics TO cliniclead_app;

-- Performance monitoring views
CREATE OR REPLACE VIEW etl_performance AS
SELECT 
    source,
    COUNT(*) as total_jobs,
    SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as successful_jobs,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed_jobs,
    AVG(EXTRACT(EPOCH FROM (completed_at - started_at))) as avg_duration_seconds,
    MAX(created_at) as last_run
FROM etl_jobs 
WHERE created_at >= NOW() - INTERVAL '30 days'
GROUP BY source
ORDER BY last_run DESC;

GRANT SELECT ON etl_performance TO cliniclead_app;