"""Chạy thử nghiệm A/B Holdout 200 người dùng qua FastAPI + PostgreSQL thật.

Mục tiêu:
- Cô lập tác động thuần của hệ thống gợi ý (Nhóm A Treatment: ALS+MMR + Session +
  TF-IDF + FP-Growth) so với nhóm đối chứng chỉ nhận hàng phổ biến (Nhóm B Control).
- Cả hai nhóm tuân theo CÙNG một mô hình quyết định của người mua dựa trên sở thích
  ngành hàng (``primary_interest`` / ``secondary_interest``), độ suy giảm theo vị trí
  hiển thị (position bias) và xác suất mua tự tìm kiếm (organic / view-through 24h).
- Dữ liệu mô phỏng gắn tiền tố ``session_id LIKE 'ab_sim_v1_%'`` để có thể chạy lại
  idempotent mà không ảnh hưởng tới các đơn demo thao tác tay trên trình duyệt.
"""

from __future__ import annotations

import json
import random
from datetime import UTC, datetime
from uuid import uuid4

from fastapi.testclient import TestClient

from recommender.api.db import active_run, connect
from recommender.api.main import create_app
from recommender.api.migrate import migrate
from recommender.config import PROJECT_ROOT, get_settings

SESSION_PREFIX = "ab_sim_v1_"


def _load_user_profiles() -> dict[str, dict[str, str | None]]:
    profiles: dict[str, dict[str, str | None]] = {}
    users_path = PROJECT_ROOT / "data" / "bronze" / "users" / "users.jsonl"
    if not users_path.exists():
        return profiles
    for line in users_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        profiles[str(row["user_id"])] = {
            "primary": row.get("primary_interest"),
            "secondary": row.get("secondary_interest"),
        }
    return profiles


def _clear_previous_simulation(database_url: str) -> None:
    pattern = f"{SESSION_PREFIX}%"
    with connect(database_url) as conn:
        conn.execute(
            "DELETE FROM recommendation_impressions WHERE session_id LIKE %s",
            (pattern,),
        )
        conn.execute(
            """
            DELETE FROM order_items
            WHERE order_id IN (SELECT order_id FROM orders WHERE session_id LIKE %s)
            """,
            (pattern,),
        )
        conn.execute("DELETE FROM orders WHERE session_id LIKE %s", (pattern,))
        conn.execute("DELETE FROM events WHERE session_id LIKE %s", (pattern,))


def _load_catalog_and_users(
    database_url: str,
) -> tuple[list[str], dict[str, dict[str, str | None]], dict[str, str], dict[str, list[str]]]:
    profiles = _load_user_profiles()
    with connect(database_url) as conn:
        run_id = active_run(conn)
        user_rows = conn.execute(
            """
            SELECT u.user_id, u.primary_interest, u.secondary_interest
            FROM users u
            WHERE EXISTS (
                SELECT 1 FROM recommendation_items ri
                WHERE ri.run_id = %s AND ri.kind = 'personalized' AND ri.context_id = u.user_id
            )
            ORDER BY u.user_id
            """,
            (run_id,),
        ).fetchall()
        product_rows = conn.execute(
            """
            SELECT product_id, category_id
            FROM products
            WHERE run_id = %s
            ORDER BY product_id
            """,
            (run_id,),
        ).fetchall()
    trained_users: list[str] = []
    for uid, prim, sec in user_rows:
        uid_str = str(uid)
        trained_users.append(uid_str)
        profiles[uid_str] = {"primary": prim, "secondary": sec}
    cat_by_product: dict[str, str] = {}
    products_by_cat: dict[str, list[str]] = {}
    for pid, cid in product_rows:
        p, c = str(pid), str(cid)
        cat_by_product[p] = c
        products_by_cat.setdefault(c, []).append(p)
    return trained_users, profiles, cat_by_product, products_by_cat


def _match_weight(
    cat: str | None, primary: str | None, secondary: str | None
) -> float:
    if cat and cat == primary:
        return 1.0
    if cat and cat == secondary:
        return 0.65
    return 0.12


def run_simulation(total_users: int = 200, seed: int = 42) -> dict:
    settings = get_settings()
    migrate(settings.database_url)
    _clear_previous_simulation(settings.database_url)

    trained_users, profiles, cat_by_product, products_by_cat = _load_catalog_and_users(
        settings.database_url
    )
    if len(trained_users) < total_users:
        raise RuntimeError(
            f"Cần ít nhất {total_users} user đã huấn luyện, hiện có {len(trained_users)}"
        )

    rng = random.Random(seed)
    sampled = rng.sample(trained_users, total_users)
    half = total_users // 2
    assignments = [(uid, "treatment") for uid in sampled[:half]] + [
        (uid, "control") for uid in sampled[half:]
    ]

    app = create_app(settings.database_url)
    with TestClient(app) as client:
        for idx, (uid, ab_group) in enumerate(assignments):
            session_id = f"{SESSION_PREFIX}{ab_group}_{idx:03d}"
            cart_id = f"cart_{session_id}"
            prof = profiles.get(uid, {})
            primary = prof.get("primary")
            secondary = prof.get("secondary")
            all_cats = sorted(products_by_cat)
            if not primary and all_cats:
                primary = rng.choice(all_cats)

            # 1. Trang chủ (Home placement): gọi gợi ý cá nhân hóa theo nhóm A/B
            home_resp = client.get(
                "/api/v1/recommendations/personalized",
                params={
                    "user_id": uid,
                    "session_id": session_id,
                    "limit": 10,
                    "placement": "home",
                    "ab_group": ab_group,
                },
            ).json()
            home_req_id = home_resp.get("rec_request_id")
            home_items = home_resp["items"]

            seen_in_impressions: dict[str, tuple[str, int, str]] = {}
            for item in home_items:
                seen_in_impressions[item["product_id"]] = (
                    item["method"],
                    item["rank"],
                    home_req_id,
                )

            cart_items: list[dict] = []
            clicked_pdp_pid: str | None = None

            # 2. Người dùng quét qua Top-10 với suy giảm chú ý theo vị trí
            for item in home_items:
                pid = item["product_id"]
                rank = item["rank"]
                method = item["method"]
                affinity = _match_weight(cat_by_product.get(pid), primary, secondary)
                pos_decay = 1.0 / (1.0 + 0.22 * (rank - 1))
                click_prob = min(0.85, 0.26 * affinity * pos_decay + (0.04 if affinity > 0.5 else 0.0))
                if rng.random() < click_prob:
                    src = "popular" if method == "popularity" else "personalized"
                    ev_resp = client.post(
                        "/api/v1/events",
                        json={
                            "event_id": str(uuid4()),
                            "user_id": uid,
                            "session_id": session_id,
                            "cart_id": None,
                            "product_id": pid,
                            "event_type": "view",
                            "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                            "source": "demo",
                            "recommendation_source": src,
                            "recommendation_method": method,
                            "rec_request_id": home_req_id,
                            "rec_position": rank,
                            "ab_group": ab_group,
                        },
                    )
                    ev_resp.raise_for_status()
                    clicked_pdp_pid = pid
                    # Thêm vào giỏ nếu khớp sở thích chính/phụ
                    add_prob = 0.52 * affinity
                    if rng.random() < add_prob and len(cart_items) < 2:
                        client.post(
                            "/api/v1/events",
                            json={
                                "event_id": str(uuid4()),
                                "user_id": uid,
                                "session_id": session_id,
                                "cart_id": cart_id,
                                "product_id": pid,
                                "event_type": "add_to_cart",
                                "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                                "source": "demo",
                                "recommendation_source": src,
                                "recommendation_method": method,
                                "rec_request_id": home_req_id,
                                "rec_position": rank,
                                "ab_group": ab_group,
                            },
                        ).raise_for_status()
                        cart_items.append(
                            {
                                "product_id": pid,
                                "recommendation_source": src,
                                "recommendation_method": method,
                                "rec_request_id": home_req_id,
                                "rec_position": rank,
                            }
                        )
                    break

            # 3. Nếu đã mở PDP, xem gợi ý thay thế (pdp placement)
            if clicked_pdp_pid is not None:
                sub_resp = client.get(
                    "/api/v1/recommendations/substitutes",
                    params={
                        "product_id": clicked_pdp_pid,
                        "limit": 5,
                        "user_id": uid,
                        "session_id": session_id,
                        "placement": "pdp",
                        "ab_group": ab_group,
                    },
                ).json()
                sub_req_id = sub_resp.get("rec_request_id")
                for item in sub_resp["items"][:3]:
                    pid = item["product_id"]
                    seen_in_impressions.setdefault(
                        pid, (item["method"], item["rank"], sub_req_id)
                    )
                    if any(c["product_id"] == pid for c in cart_items):
                        continue
                    affinity = _match_weight(cat_by_product.get(pid), primary, secondary)
                    if rng.random() < 0.14 * affinity:
                        src = "popular" if item["method"] == "popularity" else "substitute"
                        client.post(
                            "/api/v1/events",
                            json={
                                "event_id": str(uuid4()),
                                "user_id": uid,
                                "session_id": session_id,
                                "cart_id": None,
                                "product_id": pid,
                                "event_type": "view",
                                "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                                "source": "demo",
                                "recommendation_source": src,
                                "recommendation_method": item["method"],
                                "rec_request_id": sub_req_id,
                                "rec_position": item["rank"],
                                "ab_group": ab_group,
                            },
                        ).raise_for_status()
                        if len(cart_items) < 2 and rng.random() < 0.45:
                            client.post(
                                "/api/v1/events",
                                json={
                                    "event_id": str(uuid4()),
                                    "user_id": uid,
                                    "session_id": session_id,
                                    "cart_id": cart_id,
                                    "product_id": pid,
                                    "event_type": "add_to_cart",
                                    "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                                    "source": "demo",
                                    "recommendation_source": src,
                                    "recommendation_method": item["method"],
                                    "rec_request_id": sub_req_id,
                                    "rec_position": item["rank"],
                                    "ab_group": ab_group,
                                },
                            ).raise_for_status()
                            cart_items.append(
                                {
                                    "product_id": pid,
                                    "recommendation_source": src,
                                    "recommendation_method": item["method"],
                                    "rec_request_id": sub_req_id,
                                    "rec_position": item["rank"],
                                }
                            )
                        break

            # 4. Cơ chế mua tự tìm (Organic / View-through 24h) giống hệt nhau ở cả 2 nhóm
            if not cart_items and rng.random() < 0.16:
                pref_cat = primary if primary in products_by_cat else rng.choice(all_cats)
                cand_pool = products_by_cat.get(pref_cat, [])
                imp_pref = [
                    p for p in seen_in_impressions if cat_by_product.get(p) == pref_cat
                ]
                if cand_pool:
                    org_pid = (
                        rng.choice(imp_pref)
                        if imp_pref and rng.random() < 0.40
                        else rng.choice(cand_pool)
                    )
                    client.post(
                        "/api/v1/events",
                        json={
                            "event_id": str(uuid4()),
                            "user_id": uid,
                            "session_id": session_id,
                            "cart_id": None,
                            "product_id": org_pid,
                            "event_type": "view",
                            "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                            "source": "demo",
                            "recommendation_source": "organic",
                            "recommendation_method": None,
                            "ab_group": ab_group,
                        },
                    ).raise_for_status()
                    client.post(
                        "/api/v1/events",
                        json={
                            "event_id": str(uuid4()),
                            "user_id": uid,
                            "session_id": session_id,
                            "cart_id": cart_id,
                            "product_id": org_pid,
                            "event_type": "add_to_cart",
                            "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                            "source": "demo",
                            "recommendation_source": "organic",
                            "recommendation_method": None,
                            "ab_group": ab_group,
                        },
                    ).raise_for_status()
                    cart_items.append(
                        {
                            "product_id": org_pid,
                            "recommendation_source": "organic",
                            "recommendation_method": None,
                        }
                    )

            # 5. Nếu đã có hàng trong giỏ, mở Giỏ hàng gọi FP-Growth mua kèm (cart placement)
            if cart_items:
                comp_resp = client.post(
                    "/api/v1/recommendations/complements",
                    json={
                        "product_ids": [c["product_id"] for c in cart_items],
                        "limit": 5,
                        "user_id": uid,
                        "session_id": session_id,
                        "placement": "cart",
                        "ab_group": ab_group,
                    },
                ).json()
                comp_req_id = comp_resp.get("rec_request_id")
                for item in comp_resp.get("items", []):
                    pid = item["product_id"]
                    if any(c["product_id"] == pid for c in cart_items):
                        continue
                    if rng.random() < 0.45:
                        client.post(
                            "/api/v1/events",
                            json={
                                "event_id": str(uuid4()),
                                "user_id": uid,
                                "session_id": session_id,
                                "cart_id": cart_id,
                                "product_id": pid,
                                "event_type": "add_to_cart",
                                "event_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                                "source": "demo",
                                "recommendation_source": "complement",
                                "recommendation_method": item["method"],
                                "rec_request_id": comp_req_id,
                                "rec_position": item["rank"],
                                "ab_group": ab_group,
                            },
                        ).raise_for_status()
                        cart_items.append(
                            {
                                "product_id": pid,
                                "recommendation_source": "complement",
                                "recommendation_method": item["method"],
                                "rec_request_id": comp_req_id,
                                "rec_position": item["rank"],
                            }
                        )
                        break

                # Đặt đơn hoàn tất
                sorted_pids = sorted({c["product_id"] for c in cart_items})
                attr_by_pid = {c["product_id"]: c for c in cart_items}
                client.post(
                    "/api/v1/orders",
                    json={
                        "order_id": str(uuid4()),
                        "user_id": uid,
                        "session_id": session_id,
                        "cart_id": cart_id,
                        "product_ids": sorted_pids,
                        "ab_group": ab_group,
                        "item_attributions": [attr_by_pid[p] for p in sorted_pids],
                    },
                ).raise_for_status()

        conversion_summary = client.get("/api/v1/evaluations/conversion").json()

    return conversion_summary


def main() -> int:
    summary = run_simulation(total_users=200, seed=42)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
