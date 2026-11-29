import base64
import json
from io import StringIO

import joblib
import pandas as pd
from google.api_core import exceptions
from google.cloud import storage
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.model_selection import train_test_split

BUCKET = 'cloud_function_lab_hd'

# The four numeric columns. 'island' and 'sex' are strings and are left out.
FEATURES = ['bill_length_mm', 'bill_depth_mm', 'flipper_length_mm', 'body_mass_g']


def train_model(event, context):
    """Triggered by Pub/Sub to start model training."""
    message = json.loads(base64.b64decode(event['data']).decode('utf-8'))
    file_name = message.get('file')

    storage_client = storage.Client()
    bucket = storage_client.bucket(BUCKET)

    # Pub/Sub delivers at least once, so claim this message id before working.
    # if_generation_match=0 means "create only if absent", and it is atomic, so
    # two concurrent deliveries of the same message cannot both win the claim.
    marker = bucket.blob(f'_processed/{context.event_id}')
    try:
        marker.upload_from_string('', if_generation_match=0)
    except exceptions.PreconditionFailed:
        print(f'Duplicate delivery of {context.event_id}, skipping')
        return 'Duplicate delivery, skipped'

    try:
        file_contents = bucket.blob(file_name).download_as_text()
        data = pd.read_csv(StringIO(file_contents))

        # HistGradientBoosting reads NaN natively, so no imputation is needed.
        X = data[FEATURES]
        y = data['species']

        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42, stratify=y)

        clf = HistGradientBoostingClassifier(max_iter=200, random_state=42)
        clf.fit(X_train, y_train)
        accuracy = clf.score(X_test, y_test)

        model_path = '/tmp/model.pkl'
        joblib.dump(clf, model_path)
        bucket.blob('model.pkl').upload_from_filename(model_path)
    except Exception:
        marker.delete()  # release the claim so a retry can run the work again
        raise

    print(f'Model trained on {file_name}, test accuracy {accuracy:.3f}')
    return f'Model trained, test accuracy {accuracy:.3f}'
