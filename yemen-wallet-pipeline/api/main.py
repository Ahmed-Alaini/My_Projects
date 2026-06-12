from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from api.routers import metrics, cities, agents, alerts

app = FastAPI(
    title="🇾🇪 Yemen Wallet Analytics API",
    description="Real-time and historical analytics for Yemen Peak Season Wallet Platform.",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(metrics.router, prefix="/metrics", tags=["Metrics"])
app.include_router(cities.router,  prefix="/cities",  tags=["Cities"])
app.include_router(agents.router,  prefix="/agents",  tags=["Agents"])
app.include_router(alerts.router,  prefix="/alerts",  tags=["Alerts"])


@app.get("/health", tags=["Health"])
def health():
    return {"status": "ok", "platform": "Yemen Peak Season Wallet", "version": "1.0.0"}
