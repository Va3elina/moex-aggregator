"""
/api/internal/predbot/jobs/* — ручки для рутин-оценщиков бумажного бота прогнозов (Opus / Fable).

  GET  /api/internal/predbot/jobs/{id}         текст задания (вопросы рынков, без цен)
  POST /api/internal/predbot/jobs/{id}/result  ответ: {"answer": [{"key","p_yes","known","unknowable","why"}, ...]}

Server-to-server: свой shared secret X-Internal-Token = PREDBOT_INTERNAL_TOKEN (не общий с заводом и СЧА:
агент читает внешний интернет, утёкший токен открывает только эти две ручки). Приём идемпотентен и
закрывает только задание общей очереди routine_queue, связанное с этим заданием.
Хост-скрипт (/opt/zhenya-v5) ставит задания и забирает ответы сам из БД. Таблица — миграция 126.
"""
import json
import logging
import os
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.orm import Session

from api.database import get_db

logger = logging.getLogger("moex_api")

internal_router = APIRouter(prefix="/api/internal/predbot", tags=["internal-predbot"])


def _require_internal_token(x_internal_token: str = Header(default="")) -> None:
    expected = os.environ.get("PREDBOT_INTERNAL_TOKEN", "")
    if not expected or x_internal_token != expected:
        raise HTTPException(status_code=403, detail="Неверный или отсутствующий internal token")


@internal_router.get("/jobs/{job_id}", dependencies=[Depends(_require_internal_token)])
def get_job(job_id: int, db: Session = Depends(get_db)):
    job = db.execute(text("SELECT id, name, status, prompt FROM predbot_jobs WHERE id = :id"),
                     {"id": job_id}).mappings().first()
    if not job:
        raise HTTPException(status_code=404, detail="нет такого задания")
    return dict(job)


class Result(BaseModel):
    answer: list[dict[str, Any]] = Field(default_factory=list)


@internal_router.post("/jobs/{job_id}/result", dependencies=[Depends(_require_internal_token)])
def post_result(job_id: int, body: Result, db: Session = Depends(get_db)):
    job = db.execute(text("SELECT id, status, queue_id FROM predbot_jobs WHERE id = :id FOR UPDATE"),
                     {"id": job_id}).mappings().first()
    if not job:
        raise HTTPException(status_code=404, detail="нет такого задания")
    if job["status"] != "wait":
        db.commit()
        return {"status": "already"}
    if not body.answer:
        raise HTTPException(status_code=422, detail="пустой ответ")
    if job["queue_id"]:
        db.execute(text("""
            UPDATE routine_queue SET status = 'done', finished_at = now()
            WHERE id = :q AND status IN ('firing', 'running', 'queued')
        """), {"q": job["queue_id"]})
    db.execute(text("""
        UPDATE predbot_jobs SET status = 'done', answer = CAST(:a AS jsonb), answered_at = now() WHERE id = :id
    """), {"id": job_id, "a": json.dumps(body.answer, ensure_ascii=False)})
    db.commit()
    logger.info("predbot job #%s: ответ, оценок %s", job_id, len(body.answer))
    return {"status": "accepted", "n": len(body.answer)}
