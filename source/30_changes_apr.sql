-- Волна 3 — апрель 2026
BEGIN;
-- ЛС-000203 снова перепродали: Орлов → Ли (второй переход владельца)
UPDATE billing.personal_accounts SET holder_id = 1006, changed_at = '2026-04-10 12:00+03' WHERE ls_number = 'ЛС-000203';
-- погасили долг → снова open
UPDATE billing.personal_accounts SET state = 'open', changed_at = '2026-04-02 09:00+03' WHERE ls_number = 'ЛС-000205';
-- закрытие лицевого счёта (это смена статуса, не удаление)
UPDATE billing.personal_accounts SET state = 'closed', changed_at = '2026-04-01 00:00+03' WHERE ls_number = 'ЛС-000204';
-- исправили опечатку в адресе объекта → SCD1
UPDATE billing.personal_accounts SET object_address = 'пр. Мира, 40, кв. 18', changed_at = '2026-04-03 10:00+03' WHERE ls_number = 'ЛС-000202';
-- ошибочная заявка: физическое удаление → версию закрываем с close_reason = deleted
DELETE FROM billing.service_requests WHERE request_id = 7004;
INSERT INTO billing.service_requests VALUES (7005, 'ЛС-000203', 'reconnect', 'registered', NULL, '2026-04-11 09:00+03');
COMMIT;
