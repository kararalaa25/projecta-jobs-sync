"""Daily alarm: a failed run makes GitHub email the repository owner.

Counts jobs still pending a day after they were posted; automatic AI retries
are long finished by then, so these are waiting for a person.
"""
import os
from datetime import datetime, timedelta, timezone

LIMIT = int(os.getenv('PENDING_ALERT_LIMIT', '50'))


def check(db, limit=LIMIT):
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
    waiting = (db.table('job_offers').select('id', count='exact', head=True)
               .eq('status', 'pending').lt('created_at', cutoff).execute().count) or 0
    print(f'Jobs pending more than 24h: {waiting} (alert above {limit})')
    return 1 if waiting > limit else 0


if __name__ == '__main__':
    from supabase import create_client
    raise SystemExit(check(create_client(os.environ['SUPABASE_URL'], os.environ['SUPABASE_SERVICE_ROLE_KEY'])))
