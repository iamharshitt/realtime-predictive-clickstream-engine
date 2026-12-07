"""Evaluate a future-purchase model on held-out synthetic sessions."""
import json
from random import Random
from statistics import mean

from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, roc_auc_score

from clickstream import DEVICES, synthetic_session

MODEL_VERSION = "synthetic-prefix-v1"


def features(prefix):
    return [prefix.views, int(prefix.in_cart), *(int(prefix.device == name) for name in DEVICES),
            int(prefix.price > 800)]


def sessions(seed, count):
    rng = Random(seed)
    return [(prefix, int(purchase)) for _, prefix, purchase in (synthetic_session(rng) for _ in range(count))]


def train(training):
    model = LogisticRegression(random_state=0)
    model.fit([features(prefix) for prefix, _ in training], [label for _, label in training])
    return model


def training_sessions():
    return sessions(seed=42, count=2500)


def evaluate():
    training = training_sessions()
    held_out = sessions(seed=73, count=1000)
    model = train(training)
    labels = [label for _, label in held_out]
    prior = mean(label for _, label in training)
    cart_rates = {
        state: mean(label for prefix, label in training if prefix.in_cart == state)
        for state in (False, True)
    }
    predictions = {
        "training base rate": [prior] * len(labels),
        "cart-only baseline": [cart_rates[prefix.in_cart] for prefix, _ in held_out],
        "logistic regression": model.predict_proba([features(prefix) for prefix, _ in held_out])[:, 1],
    }
    return {
        "training_sessions": len(training),
        "held_out_sessions": len(held_out),
        "held_out_purchase_rate": mean(labels),
        "metrics": {
            name: {
                "roc_auc": round(roc_auc_score(labels, scores), 4),
                "brier_score": round(brier_score_loss(labels, scores), 4),
            }
            for name, scores in predictions.items()
        },
    }


if __name__ == "__main__":
    print(json.dumps(evaluate(), indent=2))
