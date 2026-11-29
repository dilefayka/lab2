-- Операционная БД биллинга энергосбытовой компании «ЛучЭнерго».
-- Схема billing, три постоянно меняющихся справочника:
--   subscribers        — абоненты: переезд (адрес/район), смена льготы, правка контактов;
--   personal_accounts  — лицевые счета (ЛС): смена владельца при продаже квартиры, смена тарифа,
--                        ограничение за долг / закрытие;
--   service_requests   — заявки: registered → assigned → in_work → done | rejected.
-- changed_at — бизнес-время изменения (ставит приложение) → valid_from в SCD2.
-- Время фиксации в БД (commit) берём из Debezium (source.ts_ms) → recorded_at. Получается «битемпорально-лайт».

CREATE SCHEMA billing;

CREATE TABLE billing.subscribers (
    subscriber_id BIGINT PRIMARY KEY,
    fio           TEXT        NOT NULL,
    phone         TEXT,
    email         TEXT,
    reg_address   TEXT        NOT NULL,
    district      TEXT        NOT NULL,
    privilege     TEXT        NOT NULL DEFAULT 'none',   -- none / veteran / large_family
    changed_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE billing.personal_accounts (
    ls_number      TEXT PRIMARY KEY,                     -- 'ЛС-000201'
    holder_id      BIGINT      NOT NULL REFERENCES billing.subscribers,
    object_address TEXT        NOT NULL,
    tariff         TEXT        NOT NULL,                 -- single / day_night / three_zone
    state          TEXT        NOT NULL,                 -- open / debt_limited / closed
    changed_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE billing.service_requests (
    request_id BIGINT PRIMARY KEY,
    ls_number  TEXT        NOT NULL REFERENCES billing.personal_accounts,
    kind       TEXT        NOT NULL,                     -- meter_replace / recalculation / reconnect
    stage      TEXT        NOT NULL,                     -- registered / assigned / in_work / done / rejected
    engineer   TEXT,
    changed_at TIMESTAMPTZ NOT NULL
);

-- REPLICA IDENTITY FULL: в WAL при UPDATE/DELETE пишется полный старый образ строки.
-- Нужен, чтобы удаление приходило со всеми полями (Debezium unwrap + rewrite), а не только с PK.
ALTER TABLE billing.subscribers       REPLICA IDENTITY FULL;
ALTER TABLE billing.personal_accounts REPLICA IDENTITY FULL;
ALTER TABLE billing.service_requests  REPLICA IDENTITY FULL;

-- Отдельный пользователь для CDC с минимальными правами (не суперюзер приложения)
CREATE ROLE cdc_reader WITH LOGIN REPLICATION PASSWORD 'cdc_reader_pwd';
GRANT USAGE ON SCHEMA billing TO cdc_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA billing TO cdc_reader;
-- публикацию создаём заранее сами (Debezium с publication.autocreate.mode=disabled)
CREATE PUBLICATION energo_pub FOR TABLE billing.subscribers, billing.personal_accounts, billing.service_requests;

-- ---------- начальное состояние на январь 2026 ----------
INSERT INTO billing.subscribers VALUES
 (1001, 'Соколов Игорь Петрович',   '+79161000001', 'sokolov@mail.test',  'ул. Гагарина, 12-5',   'Центральный', 'none',         '2026-01-15 10:00+03'),
 (1002, 'Ким Анна Сергеевна',       '+79161000002', 'kim@mail.test',      'пр. Мира, 40-18',      'Северный',    'none',         '2026-01-15 10:00+03'),
 (1003, 'Фёдоров Олег Ильич',       '+79161000003', 'fedorov@mail.test',  'ул. Лесная, 3-77',     'Заречный',    'large_family', '2026-01-15 10:00+03'),
 (1004, 'Галиева Римма Рашидовна',  '+79161000004', NULL,                 'ул. Школьная, 9-2',    'Центральный', 'none',         '2026-01-15 10:00+03'),
 (1005, 'Орлов Денис Викторович',   '+79161000005', 'orlov@mail.test',    'ул. Садовая, 21-40',   'Северный',    'none',         '2026-01-15 10:00+03');

INSERT INTO billing.personal_accounts VALUES
 ('ЛС-000201', 1001, 'ул. Гагарина, 12-5',  'single',     'open', '2026-01-15 10:00+03'),
 ('ЛС-000202', 1002, 'пр. Мира, 40-18',     'single',     'open', '2026-01-15 10:00+03'),
 ('ЛС-000203', 1001, 'ул. Новая, 1-10',     'day_night',  'open', '2026-01-15 10:00+03'),  -- вторая квартира Соколова
 ('ЛС-000204', 1003, 'ул. Лесная, 3-77',    'three_zone', 'open', '2026-01-15 10:00+03'),
 ('ЛС-000205', 1004, 'ул. Школьная, 9-2',   'single',     'debt_limited', '2026-01-15 10:00+03');

INSERT INTO billing.service_requests VALUES
 (7001, 'ЛС-000201', 'meter_replace', 'registered', NULL, '2026-01-20 09:00+03'),
 (7002, 'ЛС-000202', 'recalculation', 'registered', NULL, '2026-01-22 12:00+03'),
 (7003, 'ЛС-000205', 'reconnect',     'registered', NULL, '2026-01-25 15:00+03'),
 (7004, 'ЛС-000204', 'recalculation', 'registered', NULL, '2026-01-28 11:00+03');
