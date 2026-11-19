"""Ejecutar con el Python del entorno de APIAdmin/FastApi/service/.venv."""
import os
from pathlib import Path
import subprocess
import sys

from dotenv import load_dotenv

REPORTES = Path(__file__).resolve().parents[1]
API = REPORTES.parent / 'APIAdmin' / 'FastApi' / 'service'
load_dotenv(API / '.env')
load_dotenv(REPORTES / '.env', override=True)
env = os.environ.copy()
env['REPORTES_STORE'] = 'db'
env.pop('DEBUG', None)
env.setdefault('LOGGING_LEVEL_ROOT', 'INFO')
env.setdefault('REPORTES_DB_URL', 'jdbc:postgresql://{}:{}/{}'.format(
    env.get('POSTGRES_HOST', 'localhost'), env.get('POSTGRES_PORT', '5432'),
    env.get('POSTGRES_DB', 'anti_procrastinacion')))
env.setdefault('REPORTES_DB_USER', env.get('POSTGRES_USER', 'analytics_user'))
env.setdefault('REPORTES_DB_PASS', env.get('POSTGRES_PASSWORD', ''))
for key, value in {'RABBITMQ_HOST': 'localhost', 'RABBITMQ_PORT': '5672',
                   'RABBITMQ_USER': 'guest', 'RABBITMQ_PASS': 'guest'}.items():
    env.setdefault(key, value)
if not env['REPORTES_DB_PASS']:
    sys.exit('Falta POSTGRES_PASSWORD en APIAdmin/FastApi/service/.env o REPORTES_DB_PASS en Modulo-Reportes/.env')
jar = REPORTES / 'target' / 'mtn-reportes-0.0.1-SNAPSHOT.jar'
if not jar.exists():
    subprocess.run(['mvn', '-Dmaven.repo.local=/tmp/procas-reportes-m2', 'package'], cwd=REPORTES, env=env, check=True)
print('Reportes: PostgreSQL del admin, modo db. Esperando eventos de RabbitMQ.', flush=True)
try:
    subprocess.run(['java', '-jar', str(jar)], cwd=REPORTES, env=env, check=True)
except KeyboardInterrupt:
    pass
