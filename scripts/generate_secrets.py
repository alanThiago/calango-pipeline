from secrets import token_hex, token_urlsafe


def main() -> None:
    print(f"AIRFLOW__CORE__FERNET_KEY={token_urlsafe(32)}=")
    for name in ("AIRFLOW__API__SECRET_KEY", "AIRFLOW__API_AUTH__JWT_SECRET"):
        print(f"{name}={token_hex(32)}")
    for name in ("CALANGO_DB_PASSWORD", "AIRFLOW_DB_PASSWORD", "AIRFLOW_ADMIN_PASSWORD"):
        print(f"{name}={token_urlsafe(32)}")


if __name__ == "__main__":
    main()
