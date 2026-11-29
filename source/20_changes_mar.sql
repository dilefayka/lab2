-- Волна 2 — март 2026
BEGIN;
UPDATE billing.service_requests SET stage = 'done', changed_at = '2026-03-03 17:00+03' WHERE request_id = 7001;
UPDATE billing.service_requests SET stage = 'rejected', changed_at = '2026-03-04 11:00+03' WHERE request_id = 7002; -- «какой статус был до отклонения?»
UPDATE billing.personal_accounts SET state = 'debt_limited', changed_at = '2026-03-05 08:00+03' WHERE ls_number = 'ЛС-000202';
UPDATE billing.subscribers SET privilege = 'veteran', changed_at = '2026-03-12 10:00+03' WHERE subscriber_id = 1004;
-- «пустой» апдейт: поменялся только changed_at → change detection по хешу не должен создать версию
UPDATE billing.subscribers SET changed_at = '2026-03-15 10:00+03' WHERE subscriber_id = 1001;
-- новый абонент и новый лицевой счёт → op = c
INSERT INTO billing.subscribers VALUES
 (1006, 'Ли Мария Андреевна', '+79161000006', 'li@mail.test', 'ул. Новая, 1-10', 'Центральный', 'none', '2026-03-20 13:00+03');
COMMIT;
