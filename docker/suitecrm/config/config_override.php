<?php
/**
 * SuiteCRM Configuration Override for ClinicLead Integration
 * 
 * This file provides additional configuration for SuiteCRM to enable
 * proper API access and integration with ClinicLead CRM.
 */

// API Configuration
$sugar_config['oauth2_encryption_key'] = 'cliniclead-oauth2-key-change-in-production';
$sugar_config['api_enable'] = true;
$sugar_config['api']['timeout'] = 300;

// CORS Configuration for API access
$sugar_config['cors']['enable'] = true;
$sugar_config['cors']['origins'] = [
    'http://localhost:3000',    // Frontend development
    'http://localhost:8000',    // Backend development
    'https://app.cliniclead.com' // Production (adjust as needed)
];
$sugar_config['cors']['methods'] = ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'];
$sugar_config['cors']['headers'] = [
    'Origin',
    'Content-Type', 
    'Accept',
    'Authorization',
    'X-Requested-With',
    'X-SuiteCRM-Signature',
    'X-SuiteCRM-Timestamp'
];

// Session Configuration
$sugar_config['session_timeout'] = 28800; // 8 hours
$sugar_config['session_regenerate_id'] = true;

// Security Configuration
$sugar_config['security']['strict_user_validation'] = false;
$sugar_config['security']['passwordsetting']['SystemGeneratedPasswordON'] = false;
$sugar_config['security']['passwordsetting']['generatepasswordtmpl'] = '';

// Webhook Configuration
$sugar_config['webhook']['enable'] = true;
$sugar_config['webhook']['secret'] = 'cliniclead-webhook-secret-change-in-production';

// Email Configuration (for notifications)
$sugar_config['notify_on']['new_lead'] = true;
$sugar_config['notify_on']['lead_assignment'] = true;

// Developer Mode (disable in production)
$sugar_config['developer_mode'] = true;
$sugar_config['display_errors'] = true;
$sugar_config['log_level'] = 'debug';

// Custom Lead Source Values for ClinicLead Integration
$app_list_strings['lead_source_dom']['ClinicLead NPPES'] = 'ClinicLead NPPES';
$app_list_strings['lead_source_dom']['ClinicLead CMS'] = 'ClinicLead CMS';  
$app_list_strings['lead_source_dom']['ClinicLead Manual'] = 'ClinicLead Manual';
$app_list_strings['lead_source_dom']['ClinicLead Import'] = 'ClinicLead Import';

// Custom Lead Status Values
$app_list_strings['lead_status_dom']['Hot'] = 'Hot';
$app_list_strings['lead_status_dom']['Warm'] = 'Warm';
$app_list_strings['lead_status_dom']['Cold'] = 'Cold';

// HBOT Score Tiers
$app_list_strings['lead_tier_dom'] = [
    'platinum' => 'Platinum (90-100)',
    'gold' => 'Gold (80-89)',
    'silver' => 'Silver (60-79)', 
    'bronze' => 'Bronze (40-59)',
    'basic' => 'Basic (0-39)'
];

// Conversion Probability Values
$app_list_strings['conversion_probability_dom'] = [
    'Very High' => 'Very High (90%+)',
    'High' => 'High (70-89%)',
    'Medium' => 'Medium (40-69%)',
    'Low' => 'Low (20-39%)',
    'Very Low' => 'Very Low (<20%)'
];

// Data Source Tracking
$app_list_strings['data_source_dom'] = [
    'ClinicLead (nppes)' => 'ClinicLead (NPPES)',
    'ClinicLead (cms)' => 'ClinicLead (CMS)',
    'ClinicLead (manual)' => 'ClinicLead (Manual)',
    'ClinicLead (import)' => 'ClinicLead (Import)',
    'Direct Entry' => 'Direct Entry',
    'Other' => 'Other'
];

// Custom Field Configuration
$sugar_config['cliniclead'] = [
    'integration_enabled' => true,
    'api_version' => 'v1',
    'sync_interval' => 1800, // 30 minutes
    'batch_size' => 100,
    'webhook_url' => 'http://cliniclead-api:8000/api/v1/suitecrm/webhook',
    'custom_fields' => [
        'hbot_score_c' => 'HBOT Score',
        'lead_tier_c' => 'Lead Tier',
        'conversion_probability_c' => 'Conversion Probability',
        'data_source_c' => 'Data Source',
        'last_sync_c' => 'Last Sync',
        'lead_quality_c' => 'Lead Quality',
        'specialization_match_c' => 'Specialization Match',
        'location_score_c' => 'Location Score'
    ]
];

// Performance Optimization
$sugar_config['enable_line_editing'] = false;
$sugar_config['disable_persistent_connections'] = false;
$sugar_config['disable_count_query'] = true;
$sugar_config['list_max_entries_per_page'] = 50;
$sugar_config['list_max_entries_per_subpanel'] = 25;

// Cache Configuration
$sugar_config['cache_enable'] = true;
$sugar_config['cache_dir'] = 'cache/';
$sugar_config['external_cache_disabled'] = false;
$sugar_config['external_cache_disabled_redis'] = false;

// Redis Cache Configuration (if using Redis)
if (getenv('REDIS_HOST')) {
    $sugar_config['external_cache_disabled_redis'] = false;
    $sugar_config['cache_redis_host'] = getenv('REDIS_HOST') ?: 'suitecrm-redis';
    $sugar_config['cache_redis_port'] = getenv('REDIS_PORT') ?: 6379;
    $sugar_config['cache_redis_password'] = getenv('REDIS_PASSWORD') ?: 'redis_password';
}
?>