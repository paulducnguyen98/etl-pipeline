# db_config.py
STAGING_DB = (
    "mssql+pyodbc://@LAPTOP-T02862BV/StagingDB?"
    "driver=ODBC+Driver+17+for+SQL+Server&trusted_connection=yes&charset=utf8"
)

NDS_DB = (
    "mssql+pyodbc://@LAPTOP-T02862BV/NdsEdwDB?"
    "driver=ODBC+Driver+17+for+SQL+Server&trusted_connection=yes&charset=utf8"
)

# DDS (Data Marts) Database
DDS_DB = (
    "mssql+pyodbc://@LAPTOP-T02862BV/DdsDB?"
    "driver=ODBC+Driver+17+for+SQL+Server&trusted_connection=yes&charset=utf8"
)
