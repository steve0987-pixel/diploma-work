-- ============================================
-- SQL Queries for DBeaver Verification
-- Tasks 9, 10, 11 from diploma work
-- ============================================

-- ============================================
-- VERIFY L0 TABLES (run after L0 DAGs)
-- ============================================

-- Check stg_acc table
SELECT * FROM l0.stg_acc LIMIT 10;

-- Check stg_part table  
SELECT * FROM l0.stg_part LIMIT 10;

-- Check stg_gender table
SELECT * FROM l0.stg_gender;

-- ============================================
-- VERIFY L1 TABLES (run after L1 DAGs)
-- ============================================

-- Check account_sat table
SELECT * FROM l1.account_sat ORDER BY start_dt DESC LIMIT 10;

-- Check party_client_sat table
SELECT * FROM l1.party_client_sat LIMIT 10;

-- Check dict_gender_sat table
SELECT * FROM l1.dict_gender_sat;

-- Check acc_party_lnk table
SELECT * FROM l1.acc_party_lnk LIMIT 10;

-- ============================================
-- TASK 10: Total balance by party_key
-- Join account_sat, acc_party_lnk, party_client_sat
-- ============================================

SELECT 
    pcs.party_key, 
    pcs.full_name, 
    SUM(ac.balance) as total_balance
FROM l1.account_sat ac
JOIN l1.acc_party_lnk lnk ON ac.account_key = lnk.account_key
JOIN l1.party_client_sat pcs ON lnk.party_key = pcs.party_key
WHERE pcs.party_key IN (
    'de4c5d53bfde9cba9a2c61912aa8913c',
    'e3fea2864ade777ae659cb7bd26b3c24',
    'a2a7f427efe1435dac5b7f9aa6a468ff',
    '63b5aa3518764dd31a0ca42bec79e9e6',
    '2ac3051d2c039e96a1e313c5fed0f67f',
    'd75e225f9dcdfc8363747e37d60197d8'
)
GROUP BY pcs.party_key, pcs.full_name;

-- ============================================
-- TASK 11: Gender dictionary join
-- Join party_client_sat with dict_gender_sat
-- ============================================

SELECT 
    pcs.gender_key, 
    dg.dict_gender_key, 
    dg.dict_cd, 
    dg.dict_name
FROM l1.party_client_sat pcs
JOIN l1.dict_gender_sat dg ON pcs.gender_key = dg.dict_gender_key;
