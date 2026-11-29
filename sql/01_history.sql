-- Полная история версий (SCD2) по каждому справочнику
SELECT ls_number, version_no, holder_id, tariff, state, object_address,
       valid_from, valid_to, is_current, close_reason, src_op
FROM lake.silver.account_hist ORDER BY ls_number, version_no;

SELECT subscriber_id, version_no, fio, phone, reg_address, district, privilege,
       valid_from, valid_to, is_current, close_reason
FROM lake.silver.subscriber_hist ORDER BY subscriber_id, version_no;

SELECT request_id, version_no, ls_number, kind, stage, engineer,
       valid_from, valid_to, is_current, close_reason, src_op
FROM lake.silver.request_hist ORDER BY request_id, version_no;
