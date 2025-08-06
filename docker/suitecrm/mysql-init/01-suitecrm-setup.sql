-- SuiteCRM Database Initialization
-- This script sets up the initial SuiteCRM database with optimizations
-- for ClinicLead integration.

-- Set MySQL settings for SuiteCRM
SET GLOBAL sql_mode = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION';
SET GLOBAL innodb_buffer_pool_size = 134217728; -- 128MB
SET GLOBAL max_allowed_packet = 67108864; -- 64MB
SET GLOBAL innodb_file_per_table = 1;

-- Create SuiteCRM database if it doesn't exist
CREATE DATABASE IF NOT EXISTS suitecrm CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- Use the SuiteCRM database
USE suitecrm;

-- Create API OAuth clients table for ClinicLead integration
-- This will be populated after SuiteCRM installation
CREATE TABLE IF NOT EXISTS oauth2_clients (
    client_id VARCHAR(80) NOT NULL,
    client_secret VARCHAR(80),
    redirect_uri VARCHAR(2000),
    grant_types VARCHAR(80),
    scope VARCHAR(4000),
    user_id VARCHAR(80),
    PRIMARY KEY (client_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Create webhook configuration table
CREATE TABLE IF NOT EXISTS webhook_config (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    url VARCHAR(500) NOT NULL,
    events JSON,
    secret VARCHAR(255),
    active TINYINT DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Create sync log table for tracking ClinicLead synchronization
CREATE TABLE IF NOT EXISTS cliniclead_sync_log (
    id INT AUTO_INCREMENT PRIMARY KEY,
    operation_type ENUM('CREATE', 'UPDATE', 'DELETE') NOT NULL,
    module_name VARCHAR(50) NOT NULL,
    record_id VARCHAR(36),
    cliniclead_id VARCHAR(36),
    sync_direction ENUM('TO_SUITECRM', 'FROM_SUITECRM') NOT NULL,
    status ENUM('SUCCESS', 'ERROR', 'PENDING') NOT NULL,
    error_message TEXT,
    sync_data JSON,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_module_record (module_name, record_id),
    INDEX idx_cliniclead_id (cliniclead_id),
    INDEX idx_status (status),
    INDEX idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Create performance tracking table
CREATE TABLE IF NOT EXISTS cliniclead_performance_log (
    id INT AUTO_INCREMENT PRIMARY KEY,
    operation VARCHAR(100) NOT NULL,
    duration_ms INT NOT NULL,
    records_processed INT DEFAULT 0,
    success_count INT DEFAULT 0,
    error_count INT DEFAULT 0,
    memory_usage INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_operation (operation),
    INDEX idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Insert initial OAuth client for ClinicLead
INSERT IGNORE INTO oauth2_clients (
    client_id, 
    client_secret, 
    redirect_uri, 
    grant_types, 
    scope, 
    user_id
) VALUES (
    'cliniclead-client',
    'cliniclead-secret-change-in-production',
    'http://localhost:8000/callback',
    'password client_credentials refresh_token',
    'read write',
    NULL
);

-- Insert webhook configuration for ClinicLead
INSERT IGNORE INTO webhook_config (
    name,
    url,
    events,
    secret,
    active
) VALUES (
    'ClinicLead Integration',
    'http://cliniclead-api:8000/api/v1/suitecrm/webhook',
    '["record_created", "record_updated", "record_deleted"]',
    'cliniclead-webhook-secret-change-in-production', 
    1
);

-- Create indexes for better performance on common SuiteCRM queries
-- These will be created after SuiteCRM tables are installed

-- Procedure to create additional indexes after SuiteCRM installation
DELIMITER //
CREATE PROCEDURE CreateClinicLeadIndexes()
BEGIN
    DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END;
    
    -- Leads table indexes
    CREATE INDEX idx_leads_email1 ON leads(email1);
    CREATE INDEX idx_leads_phone_work ON leads(phone_work);
    CREATE INDEX idx_leads_date_modified ON leads(date_modified);
    CREATE INDEX idx_leads_assigned_user_id ON leads(assigned_user_id);
    CREATE INDEX idx_leads_status ON leads(status);
    CREATE INDEX idx_leads_lead_source ON leads(lead_source);
    
    -- Accounts table indexes  
    CREATE INDEX idx_accounts_email1 ON accounts(email1);
    CREATE INDEX idx_accounts_phone_office ON accounts(phone_office);
    CREATE INDEX idx_accounts_date_modified ON accounts(date_modified);
    CREATE INDEX idx_accounts_assigned_user_id ON accounts(assigned_user_id);
    CREATE INDEX idx_accounts_account_type ON accounts(account_type);
    
    -- Contacts table indexes
    CREATE INDEX idx_contacts_email1 ON contacts(email1);
    CREATE INDEX idx_contacts_phone_work ON contacts(phone_work);
    CREATE INDEX idx_contacts_date_modified ON contacts(date_modified);
    CREATE INDEX idx_contacts_assigned_user_id ON contacts(assigned_user_id);
    CREATE INDEX idx_contacts_account_id ON contacts(account_id);
    
    -- Custom fields indexes (will be created after fields are added)
    CREATE INDEX idx_leads_hbot_score_c ON leads_cstm(hbot_score_c);
    CREATE INDEX idx_leads_lead_tier_c ON leads_cstm(lead_tier_c);
    CREATE INDEX idx_leads_data_source_c ON leads_cstm(data_source_c);
    CREATE INDEX idx_leads_last_sync_c ON leads_cstm(last_sync_c);
    CREATE INDEX idx_leads_cliniclead_id_c ON leads_cstm(cliniclead_id_c);
    
END//
DELIMITER ;

-- Grant necessary permissions
GRANT SELECT, INSERT, UPDATE, DELETE ON suitecrm.* TO 'suitecrm'@'%';
GRANT CREATE, DROP, ALTER ON suitecrm.* TO 'suitecrm'@'%';
FLUSH PRIVILEGES;