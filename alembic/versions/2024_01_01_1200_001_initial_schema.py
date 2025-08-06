"""Initial schema migration for ClinicLead CRM

Revision ID: 001
Revises: 
Create Date: 2024-01-01 12:00:00.000000

This migration creates the complete initial schema for ClinicLead CRM including:
- Clinics table with geospatial support and HBOT scoring
- Review tables for Yelp and Google data
- ETL tracking and data source management
- CRM synchronization logging
- Lead scoring history and audit trail
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
import geoalchemy2

# revision identifiers, used by Alembic.
revision = '001'
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema - create all tables and indexes."""
    
    # Create clinics table
    op.create_table(
        'clinics',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique clinic identifier'),
        sa.Column('npi', sa.String(length=20), nullable=True, comment='National Provider Identifier'),
        sa.Column('name', sa.Text(), nullable=False, comment='Clinic name'),
        sa.Column('address', sa.Text(), nullable=True, comment='Street address'),
        sa.Column('city', sa.Text(), nullable=True, comment='City name'),
        sa.Column('state', sa.String(length=2), nullable=True, comment='2-character state code'),
        sa.Column('zip', sa.String(length=10), nullable=True, comment='ZIP/postal code'),
        sa.Column('phone', sa.String(length=20), nullable=True, comment='Phone number'),
        sa.Column('latitude', sa.Float(precision=8), nullable=True, comment='Geographic latitude'),
        sa.Column('longitude', sa.Float(precision=8), nullable=True, comment='Geographic longitude'),
        sa.Column('taxonomy', postgresql.ARRAY(sa.Text()), nullable=True, comment='Healthcare taxonomy codes'),
        sa.Column('hbot_score', sa.Integer(), nullable=False, server_default='0', comment='HBOT potential score (0-100)'),
        sa.Column('source_ids', postgresql.JSONB(astext_type=sa.Text()), nullable=False, server_default='{}', comment='Mapping of data source IDs'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Last update timestamp'),
        sa.CheckConstraint('hbot_score >= 0 AND hbot_score <= 100', name='ck_clinic_hbot_score_range'),
        sa.CheckConstraint('latitude IS NULL OR (latitude >= -90 AND latitude <= 90)', name='ck_clinic_latitude_range'),
        sa.CheckConstraint('longitude IS NULL OR (longitude >= -180 AND longitude <= 180)', name='ck_clinic_longitude_range'),
        sa.CheckConstraint('(latitude IS NULL AND longitude IS NULL) OR (latitude IS NOT NULL AND longitude IS NOT NULL)', name='ck_clinic_coordinates_consistent'),
        sa.CheckConstraint('length(trim(name)) > 0', name='ck_clinic_name_not_empty'),
        sa.CheckConstraint('state IS NULL OR length(state) = 2', name='ck_clinic_state_format'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('npi')
    )
    
    # Create indexes for clinics table
    op.create_index('idx_clinics_npi', 'clinics', ['npi'])
    op.create_index('idx_clinics_location', 'clinics', ['state', 'city'])
    op.create_index('idx_clinics_hbot_score', 'clinics', ['hbot_score'], postgresql_using='btree')
    op.create_index('idx_clinics_created_at', 'clinics', ['created_at'])
    op.create_index('idx_clinics_updated_at', 'clinics', ['updated_at'])
    op.create_index('idx_clinics_name_gin', 'clinics', ['name'], postgresql_using='gin', postgresql_ops={'name': 'gin_trgm_ops'})
    op.create_index('idx_clinics_source_ids', 'clinics', ['source_ids'], postgresql_using='gin')
    op.create_index('idx_clinics_state_hbot', 'clinics', ['state', 'hbot_score'])
    op.create_index('idx_clinics_city_hbot', 'clinics', ['city', 'hbot_score'])
    op.create_index('idx_clinics_taxonomy', 'clinics', ['taxonomy'], postgresql_using='gin')
    
    # Create spatial index using PostGIS function
    op.execute('CREATE INDEX idx_clinics_location_spatial ON clinics USING gist(ST_MakePoint(longitude, latitude))')
    
    # Create data_sources table
    op.create_table(
        'data_sources',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique data source identifier'),
        sa.Column('name', sa.String(length=100), nullable=False, comment='Data source name'),
        sa.Column('source_type', sa.String(length=50), nullable=False, comment='Type of data source'),
        sa.Column('endpoint_url', sa.Text(), nullable=True, comment='Source endpoint or URL'),
        sa.Column('last_sync', sa.DateTime(timezone=True), nullable=True, comment='Last successful synchronization timestamp'),
        sa.Column('sync_frequency', sa.Interval(), nullable=True, comment='How often to sync'),
        sa.Column('is_active', sa.Boolean(), nullable=False, server_default='true', comment='Whether source is currently active'),
        sa.Column('config', postgresql.JSONB(astext_type=sa.Text()), nullable=False, server_default='{}', comment='Source-specific configuration'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Last update timestamp'),
        sa.CheckConstraint("source_type IN ('ftp_csv', 'https_csv', 'api_json', 'manual_csv', 'database', 'webhook')", name='ck_data_source_type_valid'),
        sa.CheckConstraint('length(trim(name)) > 0', name='ck_data_source_name_not_empty'),
        sa.CheckConstraint("sync_frequency IS NULL OR sync_frequency > INTERVAL '0'", name='ck_data_source_sync_frequency_positive'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('name')
    )
    
    # Create indexes for data_sources table
    op.create_index('idx_data_sources_name', 'data_sources', ['name'])
    op.create_index('idx_data_sources_type', 'data_sources', ['source_type'])
    op.create_index('idx_data_sources_active', 'data_sources', ['is_active'])
    op.create_index('idx_data_sources_last_sync', 'data_sources', ['last_sync'])
    op.create_index('idx_data_sources_created_at', 'data_sources', ['created_at'])
    op.create_index('idx_data_sources_updated_at', 'data_sources', ['updated_at'])
    op.create_index('idx_data_sources_active_type', 'data_sources', ['is_active', 'source_type'])
    op.create_index('idx_data_sources_config', 'data_sources', ['config'], postgresql_using='gin')
    
    # Create etl_task_logs table
    op.create_table(
        'etl_task_logs',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique ETL task log identifier'),
        sa.Column('job_type', sa.String(length=50), nullable=False, comment='Type of ETL job'),
        sa.Column('source', sa.String(length=100), nullable=False, comment='Data source name'),
        sa.Column('status', sa.String(length=20), nullable=False, server_default='pending', comment='Current job status'),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True, comment='Job start timestamp'),
        sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True, comment='Job completion timestamp'),
        sa.Column('records_processed', sa.Integer(), nullable=False, server_default='0', comment='Total records processed'),
        sa.Column('records_success', sa.Integer(), nullable=False, server_default='0', comment='Successfully processed records'),
        sa.Column('records_failed', sa.Integer(), nullable=False, server_default='0', comment='Failed record count'),
        sa.Column('error_message', sa.Text(), nullable=True, comment='Error details if job failed'),
        sa.Column('metadata', postgresql.JSONB(astext_type=sa.Text()), nullable=False, server_default='{}', comment='Additional job-specific data'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.CheckConstraint("status IN ('pending', 'running', 'completed', 'failed', 'cancelled')", name='ck_etl_task_log_status_valid'),
        sa.CheckConstraint('records_processed >= 0', name='ck_etl_task_log_processed_non_negative'),
        sa.CheckConstraint('records_success >= 0', name='ck_etl_task_log_success_non_negative'),
        sa.CheckConstraint('records_failed >= 0', name='ck_etl_task_log_failed_non_negative'),
        sa.CheckConstraint('records_success + records_failed <= records_processed', name='ck_etl_task_log_metrics_consistent'),
        sa.CheckConstraint('started_at IS NULL OR completed_at IS NULL OR completed_at >= started_at', name='ck_etl_task_log_timing_valid'),
        sa.CheckConstraint('length(trim(job_type)) > 0', name='ck_etl_task_log_job_type_not_empty'),
        sa.CheckConstraint('length(trim(source)) > 0', name='ck_etl_task_log_source_not_empty'),
        sa.PrimaryKeyConstraint('id')
    )
    
    # Create indexes for etl_task_logs table
    op.create_index('idx_etl_task_logs_status', 'etl_task_logs', ['status'])
    op.create_index('idx_etl_task_logs_source', 'etl_task_logs', ['source'])
    op.create_index('idx_etl_task_logs_job_type', 'etl_task_logs', ['job_type'])
    op.create_index('idx_etl_task_logs_created_at', 'etl_task_logs', ['created_at'])
    op.create_index('idx_etl_task_logs_started_at', 'etl_task_logs', ['started_at'])
    op.create_index('idx_etl_task_logs_completed_at', 'etl_task_logs', ['completed_at'])
    op.create_index('idx_etl_task_logs_source_status', 'etl_task_logs', ['source', 'status'])
    op.create_index('idx_etl_task_logs_job_type_status', 'etl_task_logs', ['job_type', 'status'])
    op.create_index('idx_etl_task_logs_source_created', 'etl_task_logs', ['source', 'created_at'])
    op.create_index('idx_etl_task_logs_metadata', 'etl_task_logs', ['metadata'], postgresql_using='gin')
    
    # Create yelp_reviews table
    op.create_table(
        'yelp_reviews',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique review identifier'),
        sa.Column('clinic_id', sa.Integer(), nullable=False, comment='Reference to clinic'),
        sa.Column('yelp_id', sa.String(length=50), nullable=False, comment='Unique Yelp review identifier'),
        sa.Column('rating', sa.Integer(), nullable=False, comment='Review rating (1-5 stars)'),
        sa.Column('review_text', sa.Text(), nullable=True, comment='Full review text for NLP analysis'),
        sa.Column('review_date', sa.Date(), nullable=True, comment='Date when review was posted'),
        sa.Column('reviewer_name', sa.String(length=255), nullable=True, comment='Name of the reviewer'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.CheckConstraint('rating >= 1 AND rating <= 5', name='ck_yelp_review_rating_range'),
        sa.CheckConstraint('length(trim(yelp_id)) > 0', name='ck_yelp_review_id_not_empty'),
        sa.ForeignKeyConstraint(['clinic_id'], ['clinics.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('yelp_id')
    )
    
    # Create indexes for yelp_reviews table
    op.create_index('idx_yelp_reviews_clinic_id', 'yelp_reviews', ['clinic_id'])
    op.create_index('idx_yelp_reviews_rating', 'yelp_reviews', ['rating'])
    op.create_index('idx_yelp_reviews_date', 'yelp_reviews', ['review_date'])
    op.create_index('idx_yelp_reviews_created_at', 'yelp_reviews', ['created_at'])
    op.create_index('idx_yelp_reviews_clinic_rating', 'yelp_reviews', ['clinic_id', 'rating'])
    op.create_index('idx_yelp_reviews_clinic_date', 'yelp_reviews', ['clinic_id', 'review_date'])
    op.create_index('idx_yelp_reviews_text_gin', 'yelp_reviews', ['review_text'], postgresql_using='gin', postgresql_ops={'review_text': 'gin_trgm_ops'})
    
    # Create google_ratings table
    op.create_table(
        'google_ratings',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique rating record identifier'),
        sa.Column('clinic_id', sa.Integer(), nullable=False, comment='Reference to clinic'),
        sa.Column('place_id', sa.String(length=100), nullable=False, comment='Google Places unique identifier'),
        sa.Column('rating', sa.Numeric(precision=2, scale=1), nullable=True, comment='Average rating (1.0-5.0)'),
        sa.Column('user_ratings_total', sa.Integer(), nullable=False, server_default='0', comment='Total number of ratings'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.CheckConstraint('rating IS NULL OR (rating >= 1.0 AND rating <= 5.0)', name='ck_google_rating_range'),
        sa.CheckConstraint('user_ratings_total >= 0', name='ck_google_ratings_total_non_negative'),
        sa.CheckConstraint('length(trim(place_id)) > 0', name='ck_google_place_id_not_empty'),
        sa.ForeignKeyConstraint(['clinic_id'], ['clinics.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('place_id')
    )
    
    # Create indexes for google_ratings table
    op.create_index('idx_google_ratings_clinic_id', 'google_ratings', ['clinic_id'])
    op.create_index('idx_google_ratings_rating', 'google_ratings', ['rating'])
    op.create_index('idx_google_ratings_total', 'google_ratings', ['user_ratings_total'])
    op.create_index('idx_google_ratings_created_at', 'google_ratings', ['created_at'])
    op.create_index('idx_google_ratings_clinic_rating', 'google_ratings', ['clinic_id', 'rating'])
    op.create_index('idx_google_ratings_rating_total', 'google_ratings', ['rating', 'user_ratings_total'])
    
    # Create crm_sync_logs table
    op.create_table(
        'crm_sync_logs',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique sync log identifier'),
        sa.Column('clinic_id', sa.Integer(), nullable=False, comment='Reference to clinic'),
        sa.Column('sync_type', sa.String(length=20), nullable=False, comment='Type of sync operation'),
        sa.Column('crm_id', sa.String(length=100), nullable=True, comment='External CRM record identifier'),
        sa.Column('sync_status', sa.String(length=20), nullable=False, server_default='pending', comment='Current synchronization status'),
        sa.Column('error_message', sa.Text(), nullable=True, comment='Error details if sync failed'),
        sa.Column('sync_data', postgresql.JSONB(astext_type=sa.Text()), nullable=True, comment='Data that was synchronized'),
        sa.Column('retry_count', sa.Integer(), nullable=False, server_default='0', comment='Number of retry attempts'),
        sa.Column('last_retry_at', sa.DateTime(timezone=True), nullable=True, comment='Timestamp of last retry attempt'),
        sa.Column('synced_at', sa.DateTime(timezone=True), nullable=True, comment='Timestamp when sync was completed'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.CheckConstraint("sync_type IN ('create', 'update', 'delete', 'skip')", name='ck_crm_sync_log_type_valid'),
        sa.CheckConstraint("sync_status IN ('pending', 'in_progress', 'success', 'failed', 'skipped')", name='ck_crm_sync_log_status_valid'),
        sa.CheckConstraint('retry_count >= 0', name='ck_crm_sync_log_retry_count_non_negative'),
        sa.CheckConstraint('last_retry_at IS NULL OR retry_count > 0', name='ck_crm_sync_log_retry_consistent'),
        sa.ForeignKeyConstraint(['clinic_id'], ['clinics.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id')
    )
    
    # Create indexes for crm_sync_logs table
    op.create_index('idx_crm_sync_logs_clinic_id', 'crm_sync_logs', ['clinic_id'])
    op.create_index('idx_crm_sync_logs_sync_status', 'crm_sync_logs', ['sync_status'])
    op.create_index('idx_crm_sync_logs_sync_type', 'crm_sync_logs', ['sync_type'])
    op.create_index('idx_crm_sync_logs_crm_id', 'crm_sync_logs', ['crm_id'])
    op.create_index('idx_crm_sync_logs_synced_at', 'crm_sync_logs', ['synced_at'])
    op.create_index('idx_crm_sync_logs_created_at', 'crm_sync_logs', ['created_at'])
    op.create_index('idx_crm_sync_logs_last_retry_at', 'crm_sync_logs', ['last_retry_at'])
    op.create_index('idx_crm_sync_logs_clinic_status', 'crm_sync_logs', ['clinic_id', 'sync_status'])
    op.create_index('idx_crm_sync_logs_status_type', 'crm_sync_logs', ['sync_status', 'sync_type'])
    op.create_index('idx_crm_sync_logs_clinic_type', 'crm_sync_logs', ['clinic_id', 'sync_type'])
    op.create_index('idx_crm_sync_logs_sync_data', 'crm_sync_logs', ['sync_data'], postgresql_using='gin')
    
    # Create lead_scores table
    op.create_table(
        'lead_scores',
        sa.Column('id', sa.Integer(), nullable=False, comment='Unique lead score identifier'),
        sa.Column('clinic_id', sa.Integer(), nullable=False, comment='Reference to clinic'),
        sa.Column('score', sa.Integer(), nullable=False, comment='HBOT potential score (0-100)'),
        sa.Column('score_factors', postgresql.JSONB(astext_type=sa.Text()), nullable=False, server_default='{}', comment='Factors that contributed to the score'),
        sa.Column('calculated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='When the score was calculated'),
        sa.Column('algorithm_version', sa.String(length=20), nullable=False, server_default='1.0', comment='Version of scoring algorithm used'),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False, comment='Record creation timestamp'),
        sa.CheckConstraint('score >= 0 AND score <= 100', name='ck_lead_score_range'),
        sa.CheckConstraint('length(trim(algorithm_version)) > 0', name='ck_lead_score_algorithm_version_not_empty'),
        sa.ForeignKeyConstraint(['clinic_id'], ['clinics.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id')
    )
    
    # Create indexes for lead_scores table
    op.create_index('idx_lead_scores_clinic_id', 'lead_scores', ['clinic_id'])
    op.create_index('idx_lead_scores_score', 'lead_scores', ['score'])
    op.create_index('idx_lead_scores_calculated_at', 'lead_scores', ['calculated_at'])
    op.create_index('idx_lead_scores_created_at', 'lead_scores', ['created_at'])
    op.create_index('idx_lead_scores_algorithm_version', 'lead_scores', ['algorithm_version'])
    op.create_index('idx_lead_scores_clinic_calculated', 'lead_scores', ['clinic_id', 'calculated_at'])
    op.create_index('idx_lead_scores_score_calculated', 'lead_scores', ['score', 'calculated_at'])
    op.create_index('idx_lead_scores_factors', 'lead_scores', ['score_factors'], postgresql_using='gin')
    
    # Create triggers for updated_at columns
    op.execute("""
        CREATE OR REPLACE FUNCTION update_updated_at_column()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = NOW();
            RETURN NEW;
        END;
        $$ language 'plpgsql';
    """)
    
    op.execute("CREATE TRIGGER update_clinics_updated_at BEFORE UPDATE ON clinics FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();")
    op.execute("CREATE TRIGGER update_data_sources_updated_at BEFORE UPDATE ON data_sources FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();")
    
    # Create views for common queries
    op.execute("""
        CREATE VIEW high_hbot_clinics AS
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
    """)
    
    op.execute("""
        CREATE VIEW etl_performance AS
        SELECT 
            source,
            COUNT(*) as total_jobs,
            SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as successful_jobs,
            SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed_jobs,
            AVG(EXTRACT(EPOCH FROM (completed_at - started_at))) as avg_duration_seconds,
            MAX(created_at) as last_run
        FROM etl_task_logs 
        WHERE created_at >= NOW() - INTERVAL '30 days'
        GROUP BY source
        ORDER BY last_run DESC;
    """)


def downgrade() -> None:
    """Downgrade database schema - drop all tables and related objects."""
    
    # Drop views first
    op.execute("DROP VIEW IF EXISTS etl_performance")
    op.execute("DROP VIEW IF EXISTS high_hbot_clinics")
    
    # Drop triggers
    op.execute("DROP TRIGGER IF EXISTS update_data_sources_updated_at ON data_sources")
    op.execute("DROP TRIGGER IF EXISTS update_clinics_updated_at ON clinics")
    op.execute("DROP FUNCTION IF EXISTS update_updated_at_column()")
    
    # Drop tables in reverse dependency order
    op.drop_table('lead_scores')
    op.drop_table('crm_sync_logs')
    op.drop_table('google_ratings')
    op.drop_table('yelp_reviews')
    op.drop_table('etl_task_logs')
    op.drop_table('data_sources')
    op.drop_table('clinics')