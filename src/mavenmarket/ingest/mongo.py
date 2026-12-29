"""MongoDB helpers (pure parts are unit tested; fetch needs pymongo + network)."""


def normalize_docs(docs):
    """Make Mongo documents Spark-friendly: _id -> mongo_id string, every value as text."""
    rows = []
    for doc in docs:
        row = {}
        for key, value in doc.items():
            col = "mongo_id" if key == "_id" else key
            row[col] = None if value is None or value == "" else str(value)
        rows.append(row)
    return rows


def all_columns(rows):
    cols = []
    for row in rows:
        for key in row:
            if key not in cols:
                cols.append(key)
    return cols


def fetch_docs(uri, database, collection):
    import pymongo

    client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=20000)
    try:
        return list(client[database][collection].find({}))
    finally:
        client.close()
