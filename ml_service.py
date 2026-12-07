from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from clickstream import Prefix
from train_model import MODEL_VERSION, features, train, training_sessions


@asynccontextmanager
async def lifespan(app):
    app.state.model = train(training_sessions())
    yield


app = FastAPI(title="Synthetic purchase propensity", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ready"}


@app.post("/predict")
def predict(prefix: Prefix, request: Request):
    score = request.app.state.model.predict_proba([features(prefix)])[0, 1]
    return {"purchase_probability": float(score), "model_version": MODEL_VERSION}
