"""Central settings. Change CATALOG if your workspace uses a different catalog name."""

CATALOG = 'workspace'
SCHEMA = 'hr'
VOLUME = 'landing'

LANDING_ROOT = f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}'
EMPLOYEE_DIR = f'{LANDING_ROOT}/employees'

API_URL = 'https://jsonplaceholder.typicode.com/users'
API_FALLBACK_FILE = 'data/sample_api_users.json'   # relative to the repo root


def t(name: str) -> str:
    """Fully qualified table name, e.g. t('silver_employees') -> workspace.hr.silver_employees"""
    return f'{CATALOG}.{SCHEMA}.{name}'
