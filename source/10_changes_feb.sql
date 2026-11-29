-- Волна 1 — февраль 2026
BEGIN;
-- смена тарифа → SCD2
UPDATE billing.personal_accounts SET tariff = 'day_night', changed_at = '2026-02-01 00:00+03' WHERE ls_number = 'ЛС-000201';
-- переезд абонента → SCD2 (адрес + район)
UPDATE billing.subscribers SET reg_address = 'ул. Речная, 8-31', district = 'Заречный', changed_at = '2026-02-10 14:00+03'
 WHERE subscriber_id = 1002;
-- исправили телефон → SCD1 (новой версии быть НЕ должно, но значение обновится во всех версиях)
UPDATE billing.subscribers SET phone = '+79161009993', changed_at = '2026-02-11 09:30+03' WHERE subscriber_id = 1003;
-- Соколов продал квартиру на Новой → владелец ЛС-000203 теперь Орлов → SCD2
UPDATE billing.personal_accounts SET holder_id = 1005, changed_at = '2026-02-20 12:00+03' WHERE ls_number = 'ЛС-000203';
-- три смены этапа одной заявки в ОДНОЙ транзакции: должны получиться 3 версии в правильном порядке (по LSN)
UPDATE billing.service_requests SET stage = 'assigned', engineer = 'Белов', changed_at = '2026-02-03 10:00+03' WHERE request_id = 7001;
UPDATE billing.service_requests SET stage = 'in_work',                      changed_at = '2026-02-04 09:00+03' WHERE request_id = 7001;
UPDATE billing.service_requests SET engineer = 'Белов',                     changed_at = '2026-02-04 09:05+03' WHERE request_id = 7001; -- ничего не изменилось по сути
UPDATE billing.service_requests SET stage = 'assigned', engineer = 'Жукова', changed_at = '2026-02-05 16:00+03' WHERE request_id = 7002;
COMMIT;
