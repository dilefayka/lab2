-- Обслуживание Iceberg: микробатчи и MERGE (merge-on-read, position deletes) плодят мелкие файлы
-- и снапшоты. В проде — по расписанию (например, раз в сутки ночью).
ALTER TABLE lake.bronze.cdc_log      EXECUTE optimize(file_size_threshold => '64MB');
ALTER TABLE lake.silver.account_hist EXECUTE optimize;
ALTER TABLE lake.silver.subscriber_hist EXECUTE optimize;
ALTER TABLE lake.silver.request_hist EXECUTE optimize;
-- снапшоты старше 7 дней удаляем (time travel глубже недели не нужен; история бизнеса — в самих SCD2-таблицах)
ALTER TABLE lake.silver.account_hist EXECUTE expire_snapshots(retention_threshold => '7d');
