<?php
/**
 * Custom Fields for ClinicLead Integration
 * 
 * This file defines custom fields in SuiteCRM Leads module for 
 * ClinicLead CRM integration including HBOT scoring fields.
 */

// HBOT Score Field
$dictionary['Lead']['fields']['hbot_score_c'] = [
    'name' => 'hbot_score_c',
    'vname' => 'LBL_HBOT_SCORE',
    'type' => 'int',
    'len' => '3',
    'size' => '3',
    'comment' => 'HBOT Potential Score (0-100) from ClinicLead analysis',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled',
    'validation' => [
        'type' => 'range',
        'min' => 0,
        'max' => 100
    ]
];

// Lead Tier Field
$dictionary['Lead']['fields']['lead_tier_c'] = [
    'name' => 'lead_tier_c', 
    'vname' => 'LBL_LEAD_TIER',
    'type' => 'enum',
    'options' => 'lead_tier_dom',
    'len' => '10',
    'comment' => 'Lead tier classification based on HBOT score',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Conversion Probability Field
$dictionary['Lead']['fields']['conversion_probability_c'] = [
    'name' => 'conversion_probability_c',
    'vname' => 'LBL_CONVERSION_PROBABILITY',
    'type' => 'enum',
    'options' => 'conversion_probability_dom',
    'len' => '10',
    'comment' => 'Estimated conversion probability based on HBOT analysis',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Data Source Field
$dictionary['Lead']['fields']['data_source_c'] = [
    'name' => 'data_source_c',
    'vname' => 'LBL_DATA_SOURCE',
    'type' => 'enum',
    'options' => 'data_source_dom',
    'len' => '50',
    'comment' => 'Original data source from ClinicLead system',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Last Sync Timestamp Field
$dictionary['Lead']['fields']['last_sync_c'] = [
    'name' => 'last_sync_c',
    'vname' => 'LBL_LAST_SYNC',
    'type' => 'datetime',
    'comment' => 'Last synchronization timestamp with ClinicLead',
    'importable' => false,
    'duplicate_merge' => 'disabled',
    'audited' => false,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Lead Quality Score Field
$dictionary['Lead']['fields']['lead_quality_c'] = [
    'name' => 'lead_quality_c',
    'vname' => 'LBL_LEAD_QUALITY',
    'type' => 'decimal',
    'len' => '5',
    'precision' => '2',
    'comment' => 'Lead quality score based on data completeness and accuracy',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Specialization Match Score Field
$dictionary['Lead']['fields']['specialization_match_c'] = [
    'name' => 'specialization_match_c',
    'vname' => 'LBL_SPECIALIZATION_MATCH',
    'type' => 'decimal',
    'len' => '4',
    'precision' => '2',
    'comment' => 'How well the clinic specialization matches HBOT target profile',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Location Score Field  
$dictionary['Lead']['fields']['location_score_c'] = [
    'name' => 'location_score_c',
    'vname' => 'LBL_LOCATION_SCORE',
    'type' => 'decimal',  
    'len' => '4',
    'precision' => '2',
    'comment' => 'Geographic desirability score for HBOT service delivery',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1', 
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// ClinicLead ID Field (for linking back to source system)
$dictionary['Lead']['fields']['cliniclead_id_c'] = [
    'name' => 'cliniclead_id_c',
    'vname' => 'LBL_CLINICLEAD_ID',
    'type' => 'varchar',
    'len' => '36',
    'comment' => 'ClinicLead system ID for this record',
    'importable' => true,
    'duplicate_merge' => 'enabled',
    'duplicate_merge_dom_value' => '1',
    'audited' => false,
    'reportable' => false,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Sync Status Field
$dictionary['Lead']['fields']['sync_status_c'] = [
    'name' => 'sync_status_c',
    'vname' => 'LBL_SYNC_STATUS',
    'type' => 'enum',
    'options' => 'sync_status_dom',
    'len' => '20',
    'comment' => 'Current synchronization status with ClinicLead',
    'importable' => false,
    'duplicate_merge' => 'disabled',
    'audited' => true,
    'reportable' => true,
    'unified_search' => false,
    'merge_filter' => 'disabled'
];

// Add custom dropdown options
global $app_list_strings;

$app_list_strings['sync_status_dom'] = [
    'synced' => 'Synced',
    'pending' => 'Pending Sync',
    'error' => 'Sync Error',
    'conflict' => 'Sync Conflict',
    'manual' => 'Manual Entry'
];
?>