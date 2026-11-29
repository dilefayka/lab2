"""Какой атрибут справочника как версионируем (общий конфиг для lander и scd_builder).

scd2 — изменение → закрываем текущую версию и открываем новую (бизнесу нужна история «на дату»);
scd1 — перезапись во ВСЕХ версиях ключа без новой версии (исправления, контакты: история не нужна,
       а «старый неправильный телефон» в истории только мешает).
"""

TABLES = {
    "subscribers": dict(
        target="subscriber_hist", key="subscriber_id",
        cols={"subscriber_id": "bigint", "fio": "varchar", "phone": "varchar", "email": "varchar",
              "reg_address": "varchar", "district": "varchar", "privilege": "varchar"},
        scd2=["reg_address", "district", "privilege"],
        scd1=["fio", "phone", "email"],
    ),
    "personal_accounts": dict(
        target="account_hist", key="ls_number",
        cols={"ls_number": "varchar", "holder_id": "bigint", "object_address": "varchar",
              "tariff": "varchar", "state": "varchar"},
        scd2=["holder_id", "tariff", "state"],
        scd1=["object_address"],
    ),
    "service_requests": dict(
        target="request_hist", key="request_id",
        cols={"request_id": "bigint", "ls_number": "varchar", "kind": "varchar",
              "stage": "varchar", "engineer": "varchar"},
        scd2=["stage", "engineer"],
        scd1=["ls_number", "kind"],
    ),
}
