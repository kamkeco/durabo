"""Enqueue inside the application's own transaction, from an ORM (core contract, "Transactional
steps (E08)"): each adapter returns the psycopg connection under the ORM's transaction, to pass as
``conn=`` to ``enqueue`` or ``enqueue_many``. The task then exists if that transaction commits, and
not at all if it rolls back. ``ripresa.adapters.sqlalchemy`` needs SQLAlchemy on psycopg 3,
``ripresa.adapters.django`` Django's postgresql backend on psycopg 3 (extras ``ripresa[sqlalchemy]``
and ``ripresa[django]``)."""
