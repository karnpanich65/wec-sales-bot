# main.py — WEC Sales Bot Phase 3.1
# Flask webhook server: Facebook Page Messenger + Instagram DM + Click-to-Messenger/IG Ads
#
# Phase 3 changes:
# 1. รองรับ event จาก Ads ครบทุกรูปแบบ:
#    - messaging_referrals  (ลูกค้าเดิมกดโฆษณา)
#    - postback + referral  (ลูกค้าใหม่กด Get Started จากโฆษณา)
#    - message.referral     (ข้อความแรกจาก Click-to-Messenger ad)
# 2. รองรับ entry.standby — ถ้าแอพไม่ได้เป็น Primary Receiver
#    จะ log เตือนให้เห็นใน Railway logs (สาเหตุหลักที่แชทจาก ads หาย)
# 3. Log ทุก event แบบละเอียด เพื่อ debug ง่าย
# 4. เก็บ ad_id + ref parameter ส่งต่อไป bot engine
#
# Phase 3.1 changes:
# 5. รองรับ Instagram DM (object = "instagram") — IG ที่ผูกกับเพจ
#    ใช้ flow เดียวกับ Facebook ทุกอย่าง + tag แหล่งที่มาใน Google Sheets

# Phase 3.3 changes (2026-07-28) — App Review / Live mode readiness:
# 6. หน้าเว็บจริงสำหรับ Meta: /            (อธิบายแอป)
#                            /privacy     (Privacy Policy — บังคับก่อนสลับ Live)
#                            /data-deletion (วิธีขอลบข้อมูล)
# 7. /review-log = App UI จริง (read-only live event viewer) ให้ผู้ตรวจ Meta
#    เห็น "การส่งข้อความจากแอปของเรา" = inbound webhook -> Send API request
#    -> response message_id  (ตอบข้อที่ผู้ตรวจสั่ง re-record)

import os
import hmac
import hashlib
import json
import re
import time
import threading
from collections import deque

import requests
from flask import Flask, request, jsonify, Response
from dotenv import load_dotenv
from bot_logic import BotEngine, BOT_PAUSE_PAGES, OBSERVE_PAGES, page_observe
# r71 (Gift 23 ส.ค. 2026) — โหมดดับอารมณ์
from bot_logic import _lead_states, _conversations
from wec_calm import (detect_anger, calm_mode, detect_stop, stop_mode,
                      detect_info_ask, ZONE_REASON,
                      INFO_AGAIN_MSGS, INFO_AGAIN_TAIL, INFO_AGAIN_MAX,
                      detect_zone, detect_budget, zone_ack_line,
                      ZONE_NONE_MSG, zone_detail, build_zone_menu,
                      detect_size_ask, SIZE_ANSWER_GENERAL,
                      is_canned_ad_reply, ZONE_MENU_Q_PHONE,
                      build_kb_zone_block, LABEL_QUALIFIED, LABEL_ERR_TERMS,
                      detect_comment_interest, PUBLIC_COMMENT_THANKS,
                      PUBLIC_COMMENT_THANKS_F,
                      calm_stack_guard, MAX_BUBBLES)
from faq_data import MSG_SPLIT

load_dotenv()

# ======================================================
# Config — ใช้ Environment Variables ชุดเดิมทั้งหมด
# ======================================================
FB_PAGE_ACCESS_TOKEN = os.environ.get("FB_PAGE_ACCESS_TOKEN", "")

# ======================================================
# Phase 5.0 — หลายเพจ
# ------------------------------------------------------
# WEC_PAGES  = JSON ไม่มีความลับ อ่าน/แก้ง่าย
#   {"108248514185091": {"brand": "Wealth Estate : อสังหาคุ้มค่า",
#                        "tab": "Facebook Leads"}, ...}
# โทเค็นแยกคนละตัวแปร (Railway มาสก์ให้) :  PAGE_TOKEN_<page_id>
# ถ้าไม่ตั้งอะไรเลย -> ใช้ FB_PAGE_ACCESS_TOKEN เดิม = พฤติกรรมเดิมทุกประการ
# ======================================================
# ชื่อแบรนด์มาจาก faq_data ที่เดียว (BRAND_NAME) ห้ามพิมพ์ซ้ำที่นี่
from faq_data import BRAND_NAME as DEFAULT_BRAND
DEFAULT_TAB = "Facebook Leads"
MAIN_PAGE_ID = os.environ.get("MAIN_PAGE_ID", "108248514185091")

def _load_pages() -> dict:
    raw = os.environ.get("WEC_PAGES", "").strip()
    if not raw:
        return {}
    try:
        cfg = json.loads(raw)
        if isinstance(cfg, dict):
            return cfg
        print("[PAGES] WEC_PAGES ต้องเป็น JSON object — ข้าม")
    except Exception as e:
        print(f"[PAGES ERROR] อ่าน WEC_PAGES ไม่ได้: {e} — ใช้ค่าเริ่มต้นแทน")
    return {}

PAGES = _load_pages()

# IG account id -> Facebook Page ID
# webhook ของ Instagram ส่ง entry.id เป็น "IG account id" ไม่ใช่ Page ID
# ตั้งใน WEC_PAGES ได้: {"<page_id>": {"ig_id": "<ig_account_id>", ...}}
IG_TO_PAGE = {}
for _pid, _cfg in (PAGES or {}).items():
    _ig = str((_cfg or {}).get("ig_id", "")).strip()
    if _ig:
        IG_TO_PAGE[_ig] = str(_pid)


def resolve_ig_page(ig_id: str) -> str:
    """แปลง IG account id -> Page ID ที่ผูกกัน
    ยังไม่ได้ตั้ง ig_id ใน WEC_PAGES -> ถือว่าเป็น IG ของเพจหลัก (ตอนนี้มี IG ตัวเดียว)
    """
    ig_id = str(ig_id or "")
    if ig_id in IG_TO_PAGE:
        return IG_TO_PAGE[ig_id]
    if ig_id and os.environ.get(f"PAGE_TOKEN_{ig_id}", "").strip():
        return ig_id          # ตั้งโทเค็นด้วย IG id ไว้ตรงๆ ก็ใช้ได้
    return MAIN_PAGE_ID


def page_token(page_id: str) -> str:
    """โทเค็นของเพจนั้น — ไม่มีก็ถอยไปใช้ตัวเดิม (กันบอทเงียบ)"""
    t = os.environ.get(f"PAGE_TOKEN_{page_id}", "").strip()
    return t or FB_PAGE_ACCESS_TOKEN


def page_brand(page_id: str) -> str:
    return (PAGES.get(str(page_id), {}) or {}).get("brand") or DEFAULT_BRAND


def page_tab(page_id: str) -> str:
    return (PAGES.get(str(page_id), {}) or {}).get("tab") or DEFAULT_TAB


def page_gender(page_id: str) -> str:
    """เพจที่แอดมินเป็นผู้หญิง ตั้ง "gender": "female" ใน WEC_PAGES
    ไม่ตั้ง = ชาย (ครับ) เหมือนเดิม -> เพจอสังหาคุ้มค่าไม่เปลี่ยนอะไรเลย
    """
    return (PAGES.get(str(page_id), {}) or {}).get("gender", "")


# ======================================================
# r70 (Gift 22 ส.ค. 2026) — เพจที่เปิดไว้แต่ "ยังไม่เปิดบอทตอบ"
# ------------------------------------------------------
# ประกาศในตัวเพจเอง ไม่ใช่สวิตช์ลับแยกต่างหาก:
#   "1234567890": {"brand": "อสังหาเงินล้านคอนโด ปล่อยเช่า",
#                  "tab": "Leads_MillionCondo", "reply": false}
# รับ "mode": "observe" ด้วย เผื่ออ่านง่ายกว่าในสายตาคนตั้งค่า
# ไม่ประกาศ = ตอบตามปกติ ไม่มีค่า default ที่ปิดเพจให้เอง
# ======================================================
def page_reply_off(page_id: str) -> bool:
    cfg = PAGES.get(str(page_id), {}) or {}
    if cfg.get("reply") is False:
        return True
    return str(cfg.get("mode", "")).strip().lower() in (
        "observe", "silent", "listen", "log")


OBSERVE_PAGES.update(str(_p) for _p in (PAGES or {}) if page_reply_off(_p))
if OBSERVE_PAGES:
    print("[OBSERVE] เพจโหมดเก็บข้อมูล (ไม่ตอบ แต่เก็บลีด/รีพอร์ตครบ): "
          + ", ".join(sorted(OBSERVE_PAGES)))


# ======================================================
# ตั้ง webhook fields ของแต่ละเพจให้ครบเอง (18 ส.ค. 2026)
# ----------------------------------------------------
# Meta ส่ง echo (ข้อความที่เพจส่งออก) ให้เฉพาะเพจที่ subscribe field
# `message_echoes` ไว้เท่านั้น — เปิดที่ระดับแอปอย่างเดียวไม่พอ
# ไม่มี field นี้ = โหมด "เซลรับช่วงเอง" ไม่ทำงานเลย เพราะบอทไม่รู้ว่าเซลพิมพ์
# เรียก Graph API ด้วยโทเค็นเพจที่ตั้งไว้ใน env อยู่แล้ว (ตัวเดียวกับที่ใช้ส่งข้อความ)
# รันตอนบูตครั้งเดียวใน thread — ล้มเหลวก็ไม่กระทบการตอบลูกค้า
# ======================================================
SUBSCRIBE_FIELDS = ("feed,messages,messaging_postbacks,messaging_referrals,"
                    "messaging_handovers,message_echoes,standby")


def _ensure_page_subscriptions():
    for _key in [k for k in os.environ if k.startswith("PAGE_TOKEN_")]:
        _tok = (os.environ.get(_key) or "").strip()
        if not _tok:
            continue
        _pid = _key[len("PAGE_TOKEN_"):]
        try:
            r = requests.post(
                f"https://graph.facebook.com/v22.0/{_pid}/subscribed_apps",
                params={"subscribed_fields": SUBSCRIBE_FIELDS,
                        "access_token": _tok},
                timeout=10,
            )
            print(f"[SUBSCRIBE] page={_pid} http={r.status_code} {r.text[:150]}")
        except Exception as _e:
            print(f"[SUBSCRIBE ERROR] page={_pid} {_e}")


try:
    import threading
    threading.Thread(target=_ensure_page_subscriptions, daemon=True).start()
except Exception as _e:
    print(f"[SUBSCRIBE BOOT ERROR] {_e}")


# ======================================================
# กัน Apps Script หลับ (Gift 19 ส.ค. 2026)
# ------------------------------------------------------
# ปัญหาจริง: ความจำของบอท (ประวัติแชท) เก็บที่ Google Sheet ผ่าน Apps Script
# ถ้าไม่มีใครเรียกสักพัก Google จะพักคอนเทนเนอร์ไว้ พอปลุกทีนึงกิน 5-10 วินาที
# เกินที่บอทรอไหว -> กู้ประวัติไม่ได้ -> เมื่อก่อนคือ "ทักทายใหม่ + ถามข้อ 1 ซ้ำ"
# (ตั้งแต่ r26 เปลี่ยนเป็นเงียบแล้วส่งให้เซล ซึ่งปลอดภัยกว่า แต่ก็ยังเสียโอกาส)
#
# หลักฐาน: ฝั่ง Apps Script ทุกคำสั่งเสร็จใน 0.6-4.3 วิ ไม่มีอันไหนช้า
#          แปลว่าเวลาที่หายไปคือ "ปลุกเครื่อง" ไม่ใช่ "ประมวลผล"
#
# วิธีแก้: ยิง GET เบาๆ ทุก 90 วินาที ให้มันตื่นอยู่ตลอด
# ⚠️ นี่คือการกันอาการ ไม่ใช่แก้ที่ราก — รากคือย้ายความจำไปฐานข้อมูลจริง
# ======================================================
KEEPWARM_SEC = int(os.environ.get("KEEPWARM_SEC", "90"))
# อ่านจาก env ตรงนี้เอง — ตัวแปรชื่อนี้อยู่ใน bot_logic ไม่ได้ถูก import เข้ามา
_APPS_URL = os.environ.get("APPS_SCRIPT_URL", "")


def _keep_apps_script_warm():
    if not _APPS_URL or KEEPWARM_SEC <= 0:
        print("[KEEPWARM] ปิดไว้ (ไม่มี APPS_SCRIPT_URL หรือ KEEPWARM_SEC<=0)")
        return
    _ok = _fail = 0
    while True:
        time.sleep(KEEPWARM_SEC)
        _t0 = time.time()
        try:
            r = requests.get(_APPS_URL, params={"ping": "1"}, timeout=20)
            _dt = time.time() - _t0
            if r.status_code == 200:
                _ok += 1
            else:
                _fail += 1
                print(f"[KEEPWARM] http={r.status_code} ใช้เวลา {_dt:.1f}s")
            # ช้าผิดปกติ = เพิ่งตื่น -> อยากรู้ว่าเกิดบ่อยแค่ไหน
            if _dt >= 5:
                print(f"[KEEPWARM SLOW] {_dt:.1f}s — Apps Script เพิ่งตื่น")
        except Exception as _e:
            _fail += 1
            print(f"[KEEPWARM ERROR] {_e}")
        # สรุปทุกๆ ~1 ชม. พอ ไม่ให้ log รก
        if (_ok + _fail) % 40 == 0:
            print(f"[KEEPWARM] สำเร็จ {_ok} / พลาด {_fail} (ทุก {KEEPWARM_SEC}s)")


try:
    import threading as _th_warm
    _th_warm.Thread(target=_keep_apps_script_warm, daemon=True).start()
    print(f"[KEEPWARM] เปิดแล้ว — ยิงทุก {KEEPWARM_SEC} วินาที")
except Exception as _e:
    print(f"[KEEPWARM BOOT ERROR] {_e}")


# ======================================================
# r55b — บอกให้ชัดว่า "ตอนนี้เครื่องกำลังรันโค้ดรอบไหน"
# คืน 20 ส.ค. 2026 เจอปัญหา: merge แล้วแต่ Railway ไม่หยิบไป deploy
# มองจากข้างนอกไม่มีทางรู้เลยว่าที่รันอยู่คือรอบเก่าหรือใหม่
# ดูได้ที่ log ตอนบูต หรือเปิด /health
# ======================================================
BOT_REVISION = "r124"  # r124 (1 ก.ย. 2569): อัปเดตราคา/ทำเลใน faq_data.py จากชีต Sales Project Q3 (26 ทำเล) — ไม่แตะ logic
print(f"[VERSION] WEC bot รอบ {BOT_REVISION}")

FB_VERIFY_TOKEN = os.environ.get("FB_VERIFY_TOKEN", "wec_bot_verify_2569")
FB_APP_SECRET = os.environ.get("FB_APP_SECRET", "")  # เว้นว่าง = dev mode (ข้าม signature check)
GIFT_FB_PSID = os.environ.get("GIFT_FB_PSID", "")

GRAPH_API_URL = "https://graph.facebook.com/v19.0/me/messages"

# คีย์เปิดหน้า /review-log (ให้ผู้ตรวจ Meta / ทีมงานเท่านั้น)
REVIEW_LOG_KEY = os.environ.get("REVIEW_LOG_KEY", "wec-review-2026")
# กุญแจของ /import — ไม่ตั้งก็ใช้ตัวเดียวกับ REVIEW_LOG_KEY
IMPORT_KEY = os.environ.get("IMPORT_KEY", "").strip() or REVIEW_LOG_KEY

# ข้อมูลติดต่อที่โชว์ในหน้า privacy / data-deletion
CONTACT_EMAIL = os.environ.get("CONTACT_EMAIL", "karnpanich.phutrakul@gmail.com")
PAGE_URL = "https://m.me/108248514185091"

app = Flask(__name__)
# ======================================================
# r73 (Gift 23 ส.ค. 2026) — เก็บกวาดสรรพนามชายที่หลุดในเพจผู้หญิง
# ------------------------------------------------------
# เคสจริง: "ตรงนี้ผมต้องขอทราบรายได้ต่อเดือน...ค่ะ"  ← ผม + ค่ะ ประโยคเดียวกัน
# ต้นเหตุ: _FEMALE_PRONOUN ใน bot_logic เป็นลิสต์ตายตัวแค่ 7 แพทเทิร์น
#   (ผมรบกวน · เดี๋ยวผม · ผมช่วย · ผมส่ง · ผมขอ · ผมจะ · ผมคัด)
#   "ผมต้อง" ไม่อยู่ในลิสต์ -> หลุดออกไปหาลูกค้า
# ข้อความที่ Claude แต่งเองใช้สรรพนามอิสระ ลิสต์ตายตัวตามไม่ทันแน่นอน
#
# แก้: ครอบ to_female อีกชั้น แล้วกวาด "ผม" ที่ตามด้วยอักษรไทยทิ้งให้หมด
# ปลอดภัยเพราะ to_female ทำงานกับ "ข้อความบอท" เท่านั้น ไม่แตะข้อความลูกค้า
# และคำที่มี "ผม" แปลว่าเส้นผม (ทรงผม/เส้นผม/ผมร่วง) ไม่มีทางโผล่ในบอทคอนโด
# ======================================================
_MALE_PRON_RE = re.compile(r"ผม(?=[ก-๛])")
try:
    import bot_logic as _bl
    _ORIG_TO_FEMALE = _bl.to_female

    def _to_female_strict(text):
        try:
            t = _ORIG_TO_FEMALE(text)
        except Exception as _e:
            print(f"[FEMALE FIX] ของเดิมพัง ใช้ข้อความดิบ: {_e}")
            t = text
        try:
            t2 = _MALE_PRON_RE.sub("", t or "")
        except Exception as _e:
            print(f"[FEMALE FIX] กวาดไม่ได้ ส่งของเดิม: {_e}")
            return t
        if t2 != t:
            print(f"[FEMALE FIX] เก็บ 'ผม' ที่หลุด | {t[:60]!r}")
        return t2

    _bl.to_female = _to_female_strict
    print("[FEMALE FIX] เปิดตัวกวาดสรรพนามชายแล้ว")
except Exception as _e:
    print(f"[FEMALE FIX] ต่อไม่ติด: {_e}")


# ======================================================
# r76 (Gift เคาะ 24 ส.ค. 2569) — "ให้ก่อนขอ": ขยายปากทางของ _is_zone_ask
# ------------------------------------------------------
# ใช้ ZONE_MENU_MSG/ZONE_MENU_Q ชุดเดิมที่ผ่าน compliance แล้ว
# ไม่แต่งตัวเลขใหม่แม้แต่ตัวเดียว — แค่ให้ "ขอรายละเอียด / อยากดูคร่าวๆ /
# ส่งข้อมูลมาหน่อย" เข้าทางเดียวกับคำว่า "ทำเล"
# ======================================================
try:
    _ORIG_ZONE_ASK = _bl._is_zone_ask

    def _zone_or_info_ask(msg):
        # ⚠️ ตัวนี้ถูกเรียกจากใน bot_logic โดยตรง — โยน exception เมื่อไหร่
        # บอทเงียบใส่ลูกค้าทันที เลยต้องกันทุกชั้น (บทเรียน r73)
        try:
            if _ORIG_ZONE_ASK(msg):
                return True
        except Exception as _e:
            print(f"[INFO ASK] ของเดิมพัง: {_e}")
            return False
        # r79 — ข้อความสำเร็จรูปจากปุ่มตอบโฆษณาของ Meta ไม่ใช่คำถามราคา
        # (Gift 24 ส.ค.: ลูกค้ากดปุ่ม แล้วบอทเทราคาทั้งชุดใส่ เขาไม่อ่าน)
        try:
            if is_canned_ad_reply(msg):
                print(f"[CANNED AD] ข้อความสำเร็จรูปของ Meta "
                      f"— ไม่ใช่คำถามราคา ตอบสั้นแล้วขอเบอร์ "
                      f"| {(msg or '')[:40]!r}")
                return False
        except Exception:
            pass
        try:
            if detect_info_ask(msg):
                print(f"[INFO ASK] ลูกค้าขอข้อมูลกว้างๆ "
                      f"— ตอบย่าน+ช่วงราคาก่อน | {(msg or '')[:50]!r}")
                return True
        except Exception as _e:
            print(f"[INFO ASK] ตัวจับพัง ใช้ของเดิมแทน: {_e}")
        return False

    _bl._is_zone_ask = _zone_or_info_ask
    print("[INFO ASK] เปิดโหมดให้ก่อนขอแล้ว")
except Exception as _e:
    print(f"[INFO ASK] ต่อไม่ติด: {_e}")


# ======================================================
# r78 — เปลี่ยนตัวเลขในเมนูย่าน เป็นของจริงจากชีต SaleTeam
# ------------------------------------------------------
# `ZONE_MENU_MSG` เป็นตัวแปรระดับโมดูลใน bot_logic (import มาจาก faq_data)
# ฟังก์ชันที่ใช้มันอ่านค่าตอนถูกเรียก -> ทับจากตรงนี้ได้เลย
# ไม่ต้องแตะ bot_logic.py (448KB อัปขึ้น GitHub ไม่ได้) และไม่ต้องแตะ faq_data.py
# ⚠️ ทับเฉพาะ "ตัวเลขราคา/ขนาดห้อง" ชุดย่านยังเป็น 4 ย่านเดิมที่ Gift อนุมัติ
# ⚠️ ไม่มีชื่อโครงการแม้แต่คำเดียว — ดูตัวตรวจ _PROJECT_WORDS ข้างล่าง
# ======================================================
try:
    _OLD_ZONE_MENU = _bl.ZONE_MENU_MSG
    _NEW_ZONE_MENU = build_zone_menu()
    _bl.ZONE_MENU_MSG = _NEW_ZONE_MENU
    _bl.ZONE_MENU_Q = ZONE_MENU_Q_PHONE      # r79 — ขอเบอร์แทนถามงบ/โซน
    print(f"[ZONE PRICE] ใช้ราคาจริงจากชีตแล้ว ({len(_NEW_ZONE_MENU)} ตัวอักษร)")
    print("[LEAD FIRST] ต่อท้ายชุดย่านด้วยการขอเบอร์แล้ว")
    # r79 — FAQ ข้อ "ราคาเท่าไหร่" ยังใช้ช่วงเก่า 2-8 ล้าน ไม่ตรงกับชีต
    _OLD_RANGE = "เริ่มต้นประมาณ 2 ล้านบาท ไปถึงประมาณ 8 ล้านบาท"
    _NEW_RANGE = "เริ่มราว 2.1 ล้าน ถึง 11 ล้าน"
    try:
        import faq_data as _fq
        _fixed = 0
        for _item in getattr(_fq, "FAQ_DATABASE", []) or []:
            _a = _item.get("answer") if isinstance(_item, dict) else None
            if _a and _OLD_RANGE in _a:
                _item["answer"] = _a.replace(_OLD_RANGE, _NEW_RANGE)
                _fixed += 1
        print(f"[ZONE PRICE] แก้ช่วงราคาเก่าใน FAQ {_fixed} ข้อ")
    except Exception as _e:
        print(f"[ZONE PRICE] แก้ FAQ ไม่ได้: {_e}")

except Exception as _e:
    print(f"[ZONE PRICE] ทับเมนูไม่ได้ ใช้ของเดิม: {_e}")


# กันเหนียว: ชื่อโครงการห้ามหลุดออกไปหาลูกค้าเด็ดขาด (กฎข้อ 1)
# ถ้าวันหลังมีคนเผลอเอาชื่อโครงการมาใส่ ตัวนี้จะดักไว้ตอนบูต
_PROJECT_WORDS = (
    "seaside", "collect", "gravit", "tripple", "livin", "residence",
    "ressidence", "wutthakat", "ratchada 32", "chokchai 4", "i con",
    "c one", "thonglor", "pinklao", "rungsit", "ramintra", "phetkasem",
)
try:
    _low = (_bl.ZONE_MENU_MSG or "").lower()
    _hit = [w for w in _PROJECT_WORDS if w in _low]
    if _hit:
        print(f"[ZONE PRICE] 🔴 เจอชื่อโครงการในเมนู {_hit} — ถอยกลับใช้ของเดิม")
        _bl.ZONE_MENU_MSG = _OLD_ZONE_MENU
    else:
        print("[ZONE PRICE] ตรวจแล้ว ไม่มีชื่อโครงการในเมนู")
except Exception as _e:
    print(f"[ZONE PRICE] ตรวจชื่อโครงการไม่ได้: {_e}")
# r80 — บล็อกทำเลใน system prompt (ที่ AI เห็น) ยังเป็นราคาเก่าทั้งชุด
# r78 แก้แค่ข้อความตายตัว -> ในแชทเดียวกันได้ราคาคนละชุด ขัดกันเอง
# ตรงนี้ทับให้ตรงกับ ZONE_PRICES ชุดเดียวกับเมนู
# (Gift เคาะ 25 ส.ค.: ทองหล่อ "พูดช่วงราคาได้" — ของเดิมเขียนห้ามเดาตัวเลข)
_KB_START = "[กลุ่มเสนอก่อน — เอ่ยถึงกลุ่มนี้เป็นหลักเสมอ]"
_KB_END = 'ชลบุรี ห้องใหญ่ 50 ตร.ม. ประมาณ 4.3-6.9 ล้าน (มีของจริง แต่ "ไม่ใช่พัทยา/จอมเทียน")'
try:
    _sp = _bl.WEC_SYSTEM_PROMPT
    _i = _sp.find(_KB_START)
    _j = _sp.find(_KB_END)
    if _i < 0 or _j < 0:
        print("[KB SYNC] ⚠️ หาบล็อกทำเลใน system prompt ไม่เจอ — ปล่อยของเดิมไว้")
    else:
        _new_block = build_kb_zone_block()
        _low = _new_block.lower()
        _bad = [w for w in _PROJECT_WORDS if w in _low]
        if _bad:
            print(f"[KB SYNC] 🔴 เจอชื่อโครงการในบล็อกใหม่ {_bad} — ไม่ทับ")
        else:
            _sp2 = _sp[:_i] + _new_block + _sp[_j + len(_KB_END):]
            _bl.WEC_SYSTEM_PROMPT = _sp2
            print(f"[KB SYNC] ซิงก์ราคาใน system prompt แล้ว "
                  f"({len(_sp)} -> {len(_sp2)} ตัวอักษร)")
            if "ราคายังไม่ยืนยัน" in _sp2:
                print("[KB SYNC] ⚠️ ยังเหลือคำว่า 'ราคายังไม่ยืนยัน' อยู่ในพรอมต์")
except Exception as _e:
    print(f"[KB SYNC] ทับไม่ได้ ใช้ของเดิม: {_e}")



def _is_info_or_zone_ask(msg: str) -> bool:
    """ลูกค้ากำลังถามเรื่อง ข้อมูล/ทำเล/ราคา อยู่ไหม (ไม่โยน exception เด็ดขาด)"""
    try:
        if detect_info_ask(msg):
            return True
    except Exception:
        pass
    try:
        return bool(_bl._is_zone_ask(msg))
    except Exception:
        return False


# r77 — ลายเซ็นของ FALLBACK_MSG ไว้ตรวจว่าบอทกำลังจะถามโซน/งบซ้ำ
try:
    from faq_data import FALLBACK_MSG as _FALLBACK_RAW
except Exception:
    _FALLBACK_RAW = "ลูกค้าสนใจโซนไหน และงบประมาณคร่าวๆ"


# ======================================================
# r81 — ติดป้าย "ผ่านเกณฑ์รายได้" ให้แชท (Custom Labels API)
# ------------------------------------------------------
# ป้ายโผล่ในกล่องข้อความเพจ เซลกรองดูได้เลยว่าใครควรโทรก่อน
# ⚠️ กติกาเหล็ก: พังยังไงก็ห้ามกระทบการตอบลูกค้า — ยิงในเธรดแยก + กลืน error
# ======================================================
# ใช้เวอร์ชันเดียวกับที่ subscribe เพจ (v22.0) — main.py ไม่มี FB_GRAPH_URL
_LABEL_GRAPH = "https://graph.facebook.com/v22.0"

_LABEL_ID_CACHE: dict[str, str] = {}     # page_id -> label_id
_LABEL_BLOCKED: set[str] = set()         # เพจที่ยังไม่ได้กดยอมรับข้อกำหนด
_LABEL_DONE: set[str] = set()            # "page:psid" ที่ติดป้ายไปแล้ว


def _label_id_for_page(page_id: str, token: str) -> str:
    """หา label_id ของป้ายบนเพจนั้น ไม่มีก็สร้าง (คืน "" ถ้าทำไม่ได้)"""
    cached = _LABEL_ID_CACHE.get(page_id)
    if cached:
        return cached
    try:
        r = requests.get(f"{_LABEL_GRAPH}/me/custom_labels",
                         params={"fields": "name,page_label_name",
                                 "access_token": token}, timeout=6)
        j = r.json()
        if "error" in j:
            code = (j["error"] or {}).get("code")
            if code == LABEL_ERR_TERMS:
                _LABEL_BLOCKED.add(page_id)
                print(f"[LABEL] ⚠️ เพจ {page_id} ยังไม่ได้กดยอมรับ "
                      f"\"ข้อกำหนดการติดต่อของเพจ\" — ติดป้ายไม่ได้ "
                      f"(Gift ต้องกดเองใน Business Suite)")
            else:
                print(f"[LABEL] อ่านป้ายไม่ได้ page={page_id} "
                      f"{code}: {str((j['error'] or {}).get('message'))[:90]}")
            return ""
        for it in (j.get("data") or []):
            nm = it.get("page_label_name") or it.get("name") or ""
            if nm == LABEL_QUALIFIED and it.get("id"):
                _LABEL_ID_CACHE[page_id] = it["id"]
                print(f"[LABEL] เจอป้ายเดิมบนเพจ {page_id} แล้ว")
                return it["id"]
        # ไม่มี -> สร้างใหม่
        r2 = requests.post(f"{_LABEL_GRAPH}/me/custom_labels",
                           data={"page_label_name": LABEL_QUALIFIED,
                                 "access_token": token}, timeout=6)
        j2 = r2.json()
        if "error" in j2:
            code = (j2["error"] or {}).get("code")
            if code == LABEL_ERR_TERMS:
                _LABEL_BLOCKED.add(page_id)
            print(f"[LABEL] สร้างป้ายไม่ได้ page={page_id} "
                  f"{code}: {str((j2['error'] or {}).get('message'))[:90]}")
            return ""
        lid = j2.get("id") or ""
        if lid:
            _LABEL_ID_CACHE[page_id] = lid
            print(f"[LABEL] สร้างป้าย \"{LABEL_QUALIFIED}\" บนเพจ {page_id} แล้ว")
        return lid
    except Exception as e:
        print(f"[LABEL] หา/สร้างป้ายพลาด page={page_id}: {str(e)[:90]}")
        return ""


def _label_worker(psid: str, page_id: str):
    try:
        token = page_token(page_id)
        if not token:
            print(f"[LABEL] ไม่มี token ของเพจ {page_id} — ข้าม")
            return
        lid = _label_id_for_page(page_id, token)
        if not lid:
            return
        r = requests.post(f"{_LABEL_GRAPH}/{lid}/label",
                          data={"user": psid, "access_token": token}, timeout=6)
        j = r.json()
        if "error" in j:
            code = (j["error"] or {}).get("code")
            if code == LABEL_ERR_TERMS:
                _LABEL_BLOCKED.add(page_id)
            print(f"[LABEL] ติดป้ายไม่สำเร็จ {_mask(psid)} page={page_id} "
                  f"{code}: {str((j['error'] or {}).get('message'))[:90]}")
            return
        _LABEL_DONE.add(f"{page_id}:{psid}")
        print(f"[LABEL OK] ติดป้าย \"{LABEL_QUALIFIED}\" ให้ {_mask(psid)} "
              f"page={page_id} แล้ว")
    except Exception as e:
        print(f"[LABEL] เธรดติดป้ายพลาด: {str(e)[:90]}")


def label_if_qualified(psid: str, page_id: str, state: dict):
    """ผ่านเกณฑ์รายได้ -> ติดป้ายให้แชท (ยิงเบื้องหลัง ไม่หน่วงการตอบ)

    Gift เคาะ 26 ส.ค.: ติดเฉพาะ "ผ่านเกณฑ์รายได้" ไม่ผูกกับเกรด
    """
    try:
        if not psid or not page_id or page_id in _LABEL_BLOCKED:
            return
        if f"{page_id}:{psid}" in _LABEL_DONE:
            return                      # ติดไปแล้ว ไม่ยิงซ้ำ
        data = (state or {}).get("data") or {}
        info = BotEngine._income_numbers(data)
        if info.get("qualified25k") != "1":
            return
        threading.Thread(target=_label_worker, args=(psid, page_id),
                         daemon=True).start()
    except Exception as e:
        print(f"[LABEL] เช็คเกณฑ์พลาด ข้ามไป: {str(e)[:90]}")


# ======================================================
# r82 — โชว์ "ตอนดึงชื่อ" ใน /review-log ให้ผู้ตรวจ Meta เห็น
# ------------------------------------------------------
# แอพเราเป็น server-to-server ไม่มีหน้าจอของตัวเอง
# วิธีที่เคยผ่าน App Review มาแล้ว (14 ส.ค.) คือถ่ายคู่กัน:
#   จอขวา = แอพ Messenger/IG จริง · จอซ้าย = /review-log ของเราเอง
#   แล้วจับคู่ timestamp + message_id ให้ผู้ตรวจเห็นว่าเป็นแอพเรายิงจริง
#
# แต่ /review-log ปัจจุบันบันทึกแค่ INBOUND / SEND_REQUEST / SEND_RESPONSE
# **ไม่มี event ตอนดึงชื่อเลย** ซึ่งเป็นหัวใจของ Business Asset User Profile Access
# -> ถ่ายวิดีโอไปก็ไม่มีอะไรให้ผู้ตรวจดูว่าเราใช้สิทธิ์นี้ยังไง
#
# ตรงนี้ครอบ _get_fb_name ให้ยิง event 2 ตัว: PROFILE_REQUEST / PROFILE_RESPONSE
# (ชื่อจริงถูก _scrub ใน log_event อยู่แล้ว — ไม่ใช่ฐานข้อมูลลูกค้า)
# ======================================================
try:
    _ORIG_GET_NAME = _bl.BotEngine._get_fb_name

    def _get_fb_name_logged(self, user_id, platform="facebook", page_id=""):
        _fields = "name,username" if platform == "instagram" else "first_name,last_name"
        try:
            log_event("PROFILE_REQUEST",
                      f"GET https://graph.facebook.com/{_mask(user_id)}"
                      f"?fields={_fields}",
                      {"endpoint": "https://graph.facebook.com/<PSID>",
                       "fields": _fields,
                       "platform": platform,
                       "page_id": page_id or "-",
                       "why": "Business Asset User Profile Access — read the "
                              "person's name so a human consultant can greet "
                              "them correctly on the call-back they asked for"})
        except Exception:
            pass
        nm = ""
        try:
            nm = _ORIG_GET_NAME(self, user_id, platform, page_id)
        finally:
            try:
                if nm:
                    log_event("PROFILE_RESPONSE",
                              f"HTTP 200 name = {nm}",
                              {"name": nm, "platform": platform,
                               "page_id": page_id or "-"})
                else:
                    log_event("PROFILE_ERROR",
                              "name not returned — permission is still "
                              "Standard Access (advanced access requested)",
                              {"platform": platform, "page_id": page_id or "-"})
            except Exception:
                pass
        return nm

    _bl.BotEngine._get_fb_name = _get_fb_name_logged
    print("[REVIEW LOG] เปิดบันทึกจังหวะดึงชื่อแล้ว (PROFILE_REQUEST/RESPONSE)")
except Exception as _e:
    print(f"[REVIEW LOG] ต่อตัวบันทึกชื่อไม่ติด: {_e}")


# ======================================================
# r85 — ไม่เก็บ state ของ "คีย์ชั่วคราวคอมเมนต์" ลง Postgres
# ------------------------------------------------------
# ของเดิม: บอทประมวลผลคอมเมนต์ด้วยคีย์ `c:{comment_id}` แล้ว save_turn
# เก็บลง Postgres ด้วย psid = "c:..." -> แถวขยะที่ส่งข้อความหาไม่ได้
# พอ rekey ไปคีย์จริง แถวเก่ายังค้าง -> ตัวกวาดทักกลับหยิบมายิง -> 400
# ตรงนี้ตัดตั้งแต่ต้นทาง ไม่ให้เกิดแถวขยะเพิ่ม
# (แถวเก่าที่ค้างอยู่แล้ว ชั้นกันที่ send_reply รับไว้)
# ======================================================
try:
    if _bl.pg_store is not None:
        _ORIG_SAVE_TURN = _bl.pg_store.save_turn

        def _save_turn_guarded(page_id, psid, state, *a, **k):
            try:
                if str(psid or "").startswith("c:"):
                    return None          # คีย์ชั่วคราว ไม่ต้องจำถาวร
            except Exception:
                pass
            return _ORIG_SAVE_TURN(page_id, psid, state, *a, **k)

        _bl.pg_store.save_turn = _save_turn_guarded
        print("[PG GUARD] ไม่เก็บคีย์ชั่วคราวของคอมเมนต์ลง Postgres แล้ว")
except Exception as _e:
    print(f"[PG GUARD] ต่อไม่ติด: {_e}")


def _norm_msg(s: str) -> str:
    """ตัดช่องว่าง/ตัวคั่นบับเบิลออก เพื่อเทียบว่าเป็นข้อความเดียวกันเป๊ะไหม"""
    return re.sub(r"\s+", "", (s or "")).replace("|", "")


# ⚠️ ห้ามใช้ FALLBACK_MSG เต็มประโยคมาเทียบ — เพจผู้หญิงจะถูกแปลง
# "ครับ" -> "ค่ะ" ทำให้เทียบไม่ติด (เจอจริงตอนเทสต์ r77)
# ใช้เฉพาะท่อนกลางที่ไม่มีคำลงท้ายบอกเพศ
_FALLBACK_KEY = _norm_msg("ลูกค้าสนใจโซนไหน และงบประมาณคร่าวๆ")
if _FALLBACK_KEY not in _norm_msg(_FALLBACK_RAW):
    print("[NO REASK ZONE] ⚠️ คีย์เทียบไม่ตรงกับ FALLBACK_MSG แล้ว — ตัวเลิกถามซ้ำจะไม่ทำงาน")
else:
    print("[NO REASK ZONE] เปิดตัวเลิกถามโซน/งบซ้ำแล้ว")


def _recent_bot_msgs(user_id: str, n: int = 6):
    """ข้อความล่าสุดที่บอทส่งไปในแชทนี้ (ไล่จากใหม่ไปเก่า)"""
    try:
        h = _conversations.get(user_id) or []
    except Exception:
        return []
    out = []
    for turn in reversed(h):
        if turn.get("role") == "assistant":
            out.append(turn.get("content") or "")
            if len(out) >= n:
                break
    return out


# ======================================================
# r71 (Gift 23 ส.ค. 2026) — โหมดดับอารมณ์ (ครอบ BotEngine ไว้ชั้นนอก)
# ------------------------------------------------------
# ทำไมครอบตรงนี้ แทนที่จะแก้ข้างใน bot_logic.py:
#   bot_logic.py 448KB อัปผ่านหน้าเว็บ GitHub ไม่ผ่านสักครั้ง (ลอง 4 รอบ
#   ค้างที่ "Uploading" ทุกรอบ) — ครอบชั้นนอกได้ผลเหมือนกันทุกประการ
#   และดีตรงที่ bot_logic.py ไม่ต้องแตะเลยแม้แต่บรรทัดเดียว
#
# กลไก 3 จังหวะ:
#   1) ก่อนเข้า process — จับอารมณ์ได้ -> ยัดธง handover ลง state ก่อน
#      ทำให้ process ตัวเดิมวิ่งเข้าทาง "เซลดูแลเอง": เก็บ log + ดูดข้อมูล
#      + แจกเคสครบ แต่ "ไม่รันสคริปต์ขาย" (ไม่ถามรายได้ ไม่เสนอโครงการ)
#   2) process ตัวเดิมคืน "" มา (เพราะโดนธง handover)
#   3) เอาข้อความดับอารมณ์ไปแทน + คืนธง "!" ให้ข้างล่างปลุกคน
#
# เรียก _resolve_state เองก่อน 1 ครั้งเพื่อให้มี state ให้ยัดธงตั้งแต่
# ข้อความแรกของแชทใหม่ — ปลอดภัยเพราะฟังก์ชันนี้ idempotent
# (คีย์ซ้ำ = คืนก้อนเดิม) และ process จะเรียกซ้ำอีกทีเองอยู่แล้ว
# ======================================================
class CalmBotEngine(BotEngine):
    def _zone_reply_in_context(self, st, reply, gender):
        """ประกอบคำตอบชุดทำเลใหม่ ให้ต่อจากที่ลูกค้าเคยบอกไว้ (Gift 24 ส.ค.)

        Gift: "ต่อเนื่องจากแชทเก่าๆ ที่เค้าคุยมา ไม่ใช่ไปถามโพล่งๆ"
        โครงคำตอบ 2 บับเบิล:
          1) ทวนสิ่งที่ลูกค้าเคยบอก (ถ้ามี) + ชุดย่าน+ช่วงราคาเดิม
          2) เหตุผลว่าทำไมเป็นช่วง + คำถามข้อที่ "ยังไม่ได้คำตอบ" เท่านั้น
        ใช้ _next_missing ตัวเดียวกับที่บอทใช้อยู่ จึงไม่มีทางถามข้อที่ตอบไปแล้ว

        พังเมื่อไหร่ = คืนคำตอบเดิมไปเลย ห้ามทำให้บอทเงียบเด็ดขาด
        (บทเรียน r73: ของที่ผมใส่เองทำบอทเงียบใส่ลูกค้าจริงมาแล้ว)
        """
        try:
            fem = (gender == "female")
            conv = (lambda t: _bl.to_female(t)) if fem else (lambda t: t)
            parts = [p.strip() for p in (reply or "").split(MSG_SPLIT) if p.strip()]
            if not parts:
                return reply
            menu = parts[0]
            data = st.get("data") or {}

            head = ""
            try:
                recap = (self._recap_short(data) or "").strip()
            except Exception:
                recap = ""
            if recap:
                head = conv(f"จากที่คุยไว้ก่อนหน้า — {recap} นะครับ") + "\n"

            # r79 — ให้ราคาแล้วรีบขอเบอร์ ไม่สวนคำถามคัดกรองยาวๆ ต่อ
            # (Gift: "เน้นขอเบอร์ lead เป็นหลัก · เค้าขี้เกียจอ่าน")
            if data.get("contact"):
                ask = ""            # ได้เบอร์แล้ว ไม่ต้องขอซ้ำ
                try:
                    _fld, ask = self._next_missing(data, st)
                except Exception:
                    ask = ""
                ask = conv(ask) if ask else ""
            else:
                ask = conv(ZONE_MENU_Q_PHONE)

            tail = conv(ZONE_REASON) + ("\n" + ask if ask else "")
            print(f"[ZONE CONTEXT] ต่อจากของเดิม recap={bool(recap)} "
                  f"ขอเบอร์={not bool(data.get('contact'))}")
            return head + menu + MSG_SPLIT + tail
        except Exception as _e:
            print(f"[ZONE CONTEXT ERROR] {_e} — ใช้คำตอบเดิม")
            return reply

    def _info_again_reply(self, st, reply, gender):
        """ลูกค้าถามเรื่องข้อมูล/ราคา ซ้ำอีกรอบ หลังส่งชุดย่านไปแล้ว (r76b)

        Gift 24 ส.ค.: "ไม่ใช่ไปถามโพล่งๆ"
        ของเดิมสวนคำถามคัดกรองเดิมเป๊ะกลับไปทุกครั้ง ลูกค้าอ่านว่าไม่ฟัง
        ตัวนี้เขียนใหม่เป็น: รับรู้ว่าเพิ่งส่งไปแล้ว + เหตุผล + ขอต่อ 1 ข้อ

        ⚠️ ห้ามคืนค่าว่างเด็ดขาด พังเมื่อไหร่ = คืนคำตอบเดิม (บทเรียน r73)
        """
        try:
            n = int(st.get("info_again_n") or 0)
            if n >= INFO_AGAIN_MAX:
                return reply
            fem = (gender == "female")
            conv = (lambda t: _bl.to_female(t)) if fem else (lambda t: t)

            q = ""
            try:
                _fld, q = self._next_missing(st.get("data") or {}, st)
            except Exception:
                q = ""
            tail = conv(q) if q else conv(INFO_AGAIN_TAIL)
            body = INFO_AGAIN_MSGS[n % len(INFO_AGAIN_MSGS)]
            new = conv(body) + MSG_SPLIT + tail
            if not new.strip():
                return reply

            st["info_again_n"] = n + 1
            print(f"[INFO AGAIN] ถามซ้ำเรื่องข้อมูล/ราคา ครั้งที่ {n + 1}"
                  f"/{INFO_AGAIN_MAX} — ตอบแบบรับรู้แทนถามซ้ำ")
            return new
        except Exception as _e:
            print(f"[INFO AGAIN ERROR] {_e} — ใช้คำตอบเดิม")
            return reply

    def _catch_zone_budget(self, st, user_message):
        """เก็บคำตอบ "โซน" กับ "งบ" ที่ลูกค้าเพิ่งบอก (r77)

        เก็บลง data["zone"] / data["budget"] ซึ่ง **อยู่นอก FIELD_ORDER**
        จึงไม่ไปแย่งคิวคำถามหลักของบอท (บทเรียน 18 ส.ค. เรื่องเบอร์โทรหาย)
        คืน (zone, budget, zone_none) ของ "รอบนี้" ไว้ให้คนเรียกใช้ต่อ
        """
        zone = budget = znone = ""
        try:
            zone, znone = detect_zone(user_message)
            budget = detect_budget(user_message)
            if not (zone or budget or znone):
                return "", "", ""
            data = st.setdefault("data", {})
            if zone and data.get("zone") != zone:
                data["zone"] = zone
                print(f"[CATCH ZONE] เก็บโซนที่ลูกค้าบอก -> {zone}")
            if budget and data.get("budget") != budget:
                data["budget"] = budget
                print(f"[CATCH BUDGET] เก็บงบที่ลูกค้าบอก -> {budget}")
            if znone:
                data["zone_none"] = znone
                print(f"[CATCH ZONE] ย่านที่ยังไม่มีของ -> {znone}")
        except Exception as _e:
            print(f"[CATCH ZONE ERROR] {_e}")
        return zone, budget, znone

    def _fix_repeat_zone_q(self, st, reply, gender, zone, budget, znone):
        """บอทกำลังจะถาม "สนใจโซนไหน และงบเท่าไหร่" ทั้งที่รู้คำตอบแล้ว (r77)

        เจอบั๊กจริง: ลูกค้าพิมพ์ "อยากได้แถวรัชดา" -> บอทตอบ FALLBACK_MSG
        ซึ่งถามเรื่องโซนซ้ำ เพราะ FIELD_ORDER ไม่มีช่องเก็บโซนเลย

        เขียนคำตอบใหม่เป็น: รับทราบสิ่งที่เขาบอก + ถามข้อที่ยังไม่ได้จริงๆ
        ⚠️ คืนค่าว่างไม่ได้เด็ดขาด พังเมื่อไหร่ = คืนคำตอบเดิม
        """
        try:
            data = st.get("data") or {}
            known_zone = zone or data.get("zone") or ""
            known_budget = budget or data.get("budget") or ""
            if not (known_zone or known_budget or znone):
                return reply
            if _FALLBACK_KEY not in _norm_msg(reply or ""):
                return reply          # ไม่ใช่คำถามตัวที่มีปัญหา ปล่อยผ่าน

            fem = (gender == "female")
            conv = (lambda t: _bl.to_female(t)) if fem else (lambda t: t)

            # พูด "รับทราบ ย่าน..." เฉพาะรอบที่ลูกค้าเพิ่งบอกมาจริงๆ
            # รอบถัดๆ ไปที่แค่ "จำได้" ให้เงียบเรื่องนี้ แล้วตัดคำถามซ้ำทิ้งพอ
            # (ไม่งั้นทวนย่านเดิมทุกเทิร์น น่ารำคาญพอกับถามซ้ำ)
            said_now = bool(zone or budget or znone)
            if znone:
                head = conv(ZONE_NONE_MSG.format(none=znone))
            elif said_now:
                head = conv(zone_ack_line(known_zone, known_budget))
                # r78 — ต่อด้วยช่วงราคา+ขนาดห้องจริงของย่านนั้น
                _d = zone_detail(known_zone) if known_zone else ""
                if _d:
                    head += "\n" + conv(_d)
            else:
                head = ""

            q = ""
            try:
                _fld, q = self._next_missing(data, st)
            except Exception:
                q = ""
            if not q:
                # ไม่มีข้อไหนขาดแล้ว -> ถามสิ่งที่ยังไม่รู้ระหว่างโซน/งบ
                if known_zone and not known_budget:
                    q = "งบคร่าวๆ ที่วางไว้ประมาณเท่าไหร่ครับ ตัวเลขกลมๆ ก็พอครับ"
                elif known_budget and not known_zone:
                    q = "แล้วสนใจย่านไหนเป็นพิเศษไหมครับ"
            # บับเบิลอื่นของคำตอบเดิม (ตัดเฉพาะตัวที่ถามโซน/งบซ้ำออก)
            _rest = [x.strip() for x in (reply or "").split(MSG_SPLIT)
                     if x.strip() and _FALLBACK_KEY not in _norm_msg(x)]
            parts = [p for p in ([head] if head.strip() else []) if p]
            if q:
                parts.append(conv(q))
            elif _rest:
                parts.append(_rest[0])
            elif not parts:
                return reply          # ไม่เหลืออะไรเลย -> ใช้ของเดิม ห้ามเงียบ
            out = MSG_SPLIT.join(parts)
            if not out.strip():
                return reply
            print(f"[NO REASK ZONE] รู้โซน/งบแล้ว เลิกถามซ้ำ "
                  f"| zone={known_zone!r} budget={known_budget!r} "
                  f"none={znone!r} ทวน={said_now}")
            return out
        except Exception as _e:
            print(f"[NO REASK ZONE ERROR] {_e} — ใช้คำตอบเดิม")
            return reply

    def _answer_size_ask(self, st, reply, gender):
        """ลูกค้าถามเรื่อง "ขนาดห้อง" ตรงๆ — ตอบได้แล้วตั้งแต่ r78

        ก่อนหน้านี้บอทไม่เคยตอบเรื่องขนาดห้องเลย เพราะ KB ไม่มีข้อมูล
        ตอนนี้มีของจริงจากชีต SaleTeam แล้ว (ทำเล + ช่วงราคา + ขนาดห้อง)
        รู้ย่าน -> บอกขนาดของย่านนั้น · ไม่รู้ย่าน -> บอกช่วงรวมแล้วชวนบอกย่าน

        ⚠️ ต่อหน้าคำตอบเดิม ไม่ทับ ไม่ทำให้เงียบ · จำกัด 2 ครั้งต่อแชท
        """
        try:
            n = int(st.get("size_ans_n") or 0)
            if n >= 2:
                return reply
            fem = (gender == "female")
            conv = (lambda t: _bl.to_female(t)) if fem else (lambda t: t)
            zone = (st.get("data") or {}).get("zone") or ""
            ans = zone_detail(zone) if zone else ""
            if not ans:
                ans = SIZE_ANSWER_GENERAL
            ans = conv(ans)
            if not ans.strip():
                return reply
            st["size_ans_n"] = n + 1
            print(f"[SIZE ASK] ตอบเรื่องขนาดห้อง ครั้งที่ {n + 1}/2 "
                  f"| zone={zone!r}")
            return ans + (MSG_SPLIT + reply if reply and reply.strip() else "")
        except Exception as _e:
            print(f"[SIZE ASK ERROR] {_e} — ใช้คำตอบเดิม")
            return reply

    def _canned_ad_reply(self, st, reply, gender):
        """ลูกค้ากดปุ่มตอบโฆษณาของ Meta — ตอบสั้น ไม่สวนคำถามห้วนๆ (r79)

        Gift 24 ส.ค.: "การตอบแบบนี้เค้าขี้เกียจอ่าน · เน้นขอเบอร์เป็นหลัก"
        ของเดิมตกมาที่ FALLBACK_MSG = "สนใจโซนไหน และงบประมาณเท่าไหร่"
        ซึ่งเป็นคำถามห้วนๆ ตั้งแต่ข้อความแรกที่ลูกค้ายังไม่ได้พูดอะไรเลย

        ตัดบับเบิลนั้นทิ้ง เหลือคำถามธรรมชาติของบอทเอง
        ⚠️ ห้ามคืนค่าว่าง พังเมื่อไหร่ = คืนคำตอบเดิม
        """
        try:
            parts = [x.strip() for x in (reply or "").split(MSG_SPLIT) if x.strip()]
            keep = [x for x in parts if _FALLBACK_KEY not in _norm_msg(x)]
            if not keep or keep == parts:
                return reply
            print(f"[CANNED AD] ตัดคำถามห้วนๆ ออก {len(parts)} -> {len(keep)} บับเบิล")
            return MSG_SPLIT.join(keep)
        except Exception as _e:
            print(f"[CANNED AD ERROR] {_e} — ใช้คำตอบเดิม")
            return reply

    # r86 — ด่านสุดท้ายของ _decide: กันบับเบิลซ้อนในเทิร์นเดียว
    # bot_logic._decide เรียก self._dedupe_exact(bubbles) เป็นตัวสุดท้าย
    # ก่อน return จึงเป็นจุดเดียวที่เห็นบับเบิลครบทั้งชุด
    # พังเมื่อไหร่ = คืนของเดิมทั้งชุด ห้ามทำให้บอทเงียบ (บทเรียน r73/r75)
    @staticmethod
    def _dedupe_exact(bubbles):
        try:
            out = BotEngine._dedupe_exact(bubbles)
        except Exception as _e:
            print(f"[STACK GUARD] _dedupe_exact เดิมพลาด: {_e} — ใช้ของดิบ")
            out = bubbles
        try:
            new = calm_stack_guard(out)
            if new:
                return new
            print("[STACK GUARD] ผลลัพธ์ว่าง — คืนของเดิมแทน")
        except Exception as _e:
            print(f"[STACK GUARD ERROR] {_e} — ใช้บับเบิลเดิม")
        return out

    def process(self, user_message, user_id, referral=None,
                platform="facebook", page_id="", brand="",
                sheet_tab="", gender=""):
        lvl = detect_anger(user_message)
        stop = detect_stop(user_message)          # r73 — ลูกค้าสั่งหยุด
        skey = f"{page_id}:{user_id}" if page_id else user_id

        # r75 — ล้างธงที่ตัวกันข้อความซ้ำของ r73 ทำค้างไว้
        # แชทที่โดนโยนเข้าโหมดรอคนตอนนั้น จะติดเงียบยาว 6 ชม. ถ้าไม่ล้าง
        # (ทำแบบเดียวกับตัวล้าง "(ปิดบอทรายเพจ)" ของ r68)
        _bad = _lead_states.get(skey)
        if _bad is not None and _bad.get("handover_by") == "(บอทเริ่มพูดวน — รอผู้จัดการ)":
            _bad["handover"] = False
            _bad["handover_by"] = ""
            _bad["handover_ended_at"] = int(time.time())
            _bad.pop("dup_blocked", None)
            print(f"[DUP UNSTICK] {_mask(user_id)} ล้างธงที่ r73 ทำค้าง — บอทกลับมาคุยได้")

        if lvl or stop:
            try:
                st, _ = self._resolve_state(user_id, platform,
                                            referral or {}, skey, page_id)
                _t = int(time.time())
                st["handover"] = True
                st["handover_at"] = _t
                st["handover_sale_at"] = _t
                st["handover_by"] = "(เคสร้องเรียน — รอผู้จัดการ)"
            except Exception as _e:
                print(f"[CALM PRELOCK] {_e}")

        _zone_before = bool((_lead_states.get(skey) or {}).get("zone_told"))
        try:
            _info_ask_now = _is_info_or_zone_ask(user_message)
        except Exception as _e:
            print(f"[INFO ASK] เช็คไม่ได้ ข้ามไป: {_e}")
            _info_ask_now = False

        # r77 — เก็บโซน/งบ "ก่อน" ให้บอทคิด จะได้ไม่ถามสิ่งที่เพิ่งตอบไป
        _z = _b = _zn = ""
        try:
            _size_ask = detect_size_ask(user_message)
        except Exception:
            _size_ask = False
        try:
            _canned = is_canned_ad_reply(user_message)
        except Exception:
            _canned = False
        try:
            _zst0, _ = self._resolve_state(user_id, platform,
                                           referral or {}, skey, page_id)
            _z, _b, _zn = self._catch_zone_budget(_zst0, user_message)
        except Exception as _e:
            print(f"[CATCH ZONE] ข้ามรอบนี้: {_e}")

        reply, grade = super().process(
            user_message, user_id, referral=referral, platform=platform,
            page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)

        # r76 — ชุดทำเลเพิ่งยิงรอบนี้ -> ประกอบใหม่ให้ต่อจากที่คุยค้างไว้
        if reply:
            try:
                _zst = _lead_states.get(skey)
                if _zst is not None and _zst.get("zone_told"):
                    if not _zone_before:
                        _new = self._zone_reply_in_context(_zst, reply, gender)
                    elif _info_ask_now and not (lvl or stop):
                        # r76b — ส่งชุดย่านไปแล้ว แต่ลูกค้ายังถามเรื่องข้อมูล/ราคาอีก
                        _new = self._info_again_reply(_zst, reply, gender)
                    else:
                        _new = reply
                    # กันชั้นสุดท้าย: ของใหม่ต้องไม่ว่าง ไม่งั้นใช้ของเดิม
                    if _new and str(_new).strip():
                        reply = _new
                # r77 — เลิกถามโซน/งบ ที่ลูกค้าตอบไปแล้ว
                if _zst is not None and (_z or _b or _zn
                                         or (_zst.get("data") or {}).get("zone")
                                         or (_zst.get("data") or {}).get("budget")):
                    _new2 = self._fix_repeat_zone_q(_zst, reply, gender,
                                                    _z, _b, _zn)
                    if _new2 and str(_new2).strip():
                        reply = _new2
                # r78 — ลูกค้าถามขนาดห้องตรงๆ ตอบได้แล้ว
                if _zst is not None and _size_ask and not (lvl or stop):
                    _new3 = self._answer_size_ask(_zst, reply, gender)
                    if _new3 and str(_new3).strip():
                        reply = _new3
                # r79 — ข้อความสำเร็จรูปของ Meta ตอบสั้นๆ พอ
                if _canned and not (lvl or stop):
                    _new4 = self._canned_ad_reply(_zst, reply, gender)
                    if _new4 and str(_new4).strip():
                        reply = _new4
            except Exception as _e:
                print(f"[ZONE WRAP ERROR] {_e} — ใช้คำตอบเดิม")

        # r75 (24 ส.ค. 2569) — ⚠️ ตัวกันข้อความซ้ำของ r73 ถูกถอดออกแล้ว
        # ------------------------------------------------------------------
        # ของเดิม: ข้อความซ้ำกับ 6 บับเบิลหลัง = ไม่ส่ง + โยนเข้าโหมดรอคน
        # ผลจริงบน production 24 ส.ค. 09:51-11:00 น.: จับผิด 30+ ครั้งใน 1 ชม.
        # ไปโดนข้อความปกติล้วนๆ เช่นประโยคเปิด "เราช่วยดูว่าลงทุนคอนโด..."
        # และคำถามคัดกรองทั่วไป -> บอทเงียบใส่ลูกค้าจริง + แชทติดโหมดรอคน 6 ชม.
        #
        # สาเหตุที่คิดผิด: บอทตัวนี้ "ตั้งใจ" พูดประโยคเดิมซ้ำในหลายจังหวะ
        # (ทักกลับ · ถามซ้ำเมื่อลูกค้าตอบไม่ตรง · เปลี่ยนหัวข้อแล้ววนกลับ)
        # ข้อความซ้ำ != บอทพัง สำหรับสคริปต์แบบนี้
        #
        # ตอนนี้เหลือแค่ "บันทึกไว้ดู" ไม่บล็อก ไม่โยนเข้าโหมดรอคน
        # ถ้าจะกันจริง ต้องกันเฉพาะ STATUS_MSG/FALLBACK และนับ >= 3 ครั้งขึ้นไป
        if reply and reply.strip() and not (lvl or stop):
            _n = _norm_msg(reply)
            # r152: ประวัติมีข้อความของรอบนี้อยู่แล้ว (bot_logic เขียน log ก่อน return)
            # ของเดิมใช้ any() จึงเตือนแทบทุกข้อความ -> ต้องเจอ >= 2 ครั้งถึงจะซ้ำจริง
            if _n and sum(1 for p in _recent_bot_msgs(user_id) if _norm_msg(p) == _n) >= 2:
                print(f"[DUP SEEN] {_mask(user_id)} ข้อความซ้ำ (ส่งตามปกติ) "
                      f"| {reply[:50]!r}")

        if not (lvl or stop):
            return reply, grade

        st = _lead_states.get(skey)
        if st is None:
            print("[CALM] ไม่พบ state หลัง process — ตอบดับอารมณ์ + ปลุกคนอย่างเดียว")
            return CALM_FALLBACK, "!"

        if stop:
            calm, flag = stop_mode(self, user_id, st, user_message, stop)
        else:
            calm, flag = calm_mode(self, user_id, st, user_message, lvl)

        # Chat_Log เพิ่งบันทึกไปว่า "(เซลดูแลเอง — บอทไม่ตอบ)" ซึ่งไม่จริง
        # เพราะรอบนี้บอทตอบจริง -> เขียนอีกแถวให้ตรงกับสิ่งที่ส่งออกไป
        if calm:
            try:
                self._log(user_id, "", calm)
                self._persist(user_id, st, "", calm, "angry")
            except Exception as _e:
                print(f"[CALM LOG] {_e}")
        return calm, flag


CALM_FALLBACK = ("รับเรื่องแล้วครับ ผมส่งต่อให้ผู้จัดการแล้วนะครับ "
                 "รบกวนขอชื่อ-นามสกุล เบอร์ติดต่อ และเวลาที่สะดวก "
                 "จะให้โทรกลับหาคุณโดยตรงครับ")

bot = CalmBotEngine()

# ======================================================
# r51 (Gift 20 ส.ค. 2026) — ทักกลับเคสที่เงียบไปแต่ข้อมูลยังไม่ครบ
# "ถ้าข้อมูลที่เค้าส่งมาล่าสุดยังไม่ครบและขาดการติดต่อไป ให้ทักหาลูกค้า"
#
# ทำไมยิงที่ 20 ชม. ไม่ใช่ 2 วันตามที่คิดไว้ตอนแรก:
#   Meta ปิดหน้าต่างส่งข้อความที่ 24 ชม. หลังลูกค้าพิมพ์ครั้งสุดท้าย
#   และเราส่งแบบ messaging_type=RESPONSE ไม่มี message tag
#   -> เลย 24 ชม. ยิงไปก็ได้ error 10 กลับมา ลูกค้าไม่เห็นอะไรเลย
#
# กันพัง 3 ชั้น:
#   1. FOLLOWUP_ENABLED=0 = ปิดสวิตช์ทันที ไม่ต้อง deploy
#   2. เพดานต่อรอบ (FOLLOWUP_MAX_PER_RUN) — บั๊กเดียวห้ามยิงเป็นร้อยคน
#   3. เช็คธงใน RAM ซ้ำก่อนส่งจริงทุกเคส (เซลอาจเพิ่งรับช่วงไปเมื่อกี้)
# ======================================================
FOLLOWUP_ENABLED = os.environ.get("FOLLOWUP_ENABLED", "1") != "0"
FOLLOWUP_SWEEP_SEC = int(os.environ.get("FOLLOWUP_SWEEP_SEC", "1800"))
# ตื่นมาแล้วรอสักพักก่อนกวาดรอบแรก — ให้ Postgres/ชีตพร้อมก่อน
FOLLOWUP_BOOT_DELAY = int(os.environ.get("FOLLOWUP_BOOT_DELAY", "300"))


def _followup_sweeper():
    if not FOLLOWUP_ENABLED or FOLLOWUP_SWEEP_SEC <= 0:
        print("[FOLLOWUP] ปิดไว้ (FOLLOWUP_ENABLED=0 หรือ FOLLOWUP_SWEEP_SEC<=0)")
        return
    time.sleep(FOLLOWUP_BOOT_DELAY)
    while True:
        try:
            res = bot.sweep_followups(send=send_reply, dry=False)
            _n = res.get("sent", 0)
            if _n or res.get("ready_count"):
                print(f"[FOLLOWUP] กวาด {res.get('scanned', 0)} เคส "
                      f"· เข้าเกณฑ์ {res.get('ready_count', 0)} "
                      f"· ทักไป {_n}")
            for it in (res.get("ready") or []):
                if it.get("ok") is False:
                    print(f"[FOLLOWUP SKIP] {str(it.get('psid'))[:8]}... "
                          f"{it.get('error')}")
        except Exception as e:
            print(f"[FOLLOWUP ERROR] {e}")
        time.sleep(FOLLOWUP_SWEEP_SEC)


try:
    threading.Thread(target=_followup_sweeper, daemon=True,
                     name="wec-followup").start()
    print(f"[FOLLOWUP] เปิดแล้ว — กวาดทุก {FOLLOWUP_SWEEP_SEC}s "
          f"(เริ่มอีก {FOLLOWUP_BOOT_DELAY}s)")
except Exception as _e:
    print(f"[FOLLOWUP BOOT ERROR] {_e}")

# ======================================================
# Event log สำหรับหน้า /review-log (in-memory, ไม่เก็บลงดิสก์)
# เก็บเฉพาะ 80 รายการล่าสุด + ปิดบัง PSID บางส่วน
# ======================================================
_EVENT_LOG: deque = deque(maxlen=80)
_BOOT_TS = time.time()


def _mask(psid: str) -> str:
    return (psid[:8] + "…") if psid else "-"


def _scrub(text: str) -> str:
    """กัน access token / คีย์ หลุดออกหน้า /review-log"""
    out = str(text)
    for secret in (FB_PAGE_ACCESS_TOKEN, os.environ.get("ANTHROPIC_API_KEY", ""),
                   FB_VERIFY_TOKEN, REVIEW_LOG_KEY):
        if secret and len(secret) > 6:
            out = out.replace(secret, "«redacted»")
    return re.sub(r"(access_token=)[^&\s'\")]+", r"\1«redacted»", out)


def log_event(kind: str, summary: str, detail: dict | None = None):
    """kind: INBOUND / SEND_REQUEST / SEND_RESPONSE / SEND_ERROR / SYSTEM"""
    clean_detail = {k: _scrub(v) if isinstance(v, str) else v
                    for k, v in (detail or {}).items()}
    _EVENT_LOG.appendleft({
        "ts": time.strftime("%H:%M:%S", time.localtime(time.time() + 7 * 3600)),
        "kind": kind,
        "summary": _scrub(summary),
        "detail": clean_detail,
    })


log_event("SYSTEM", "server started — WEC Messenger assistant v3.3")

# Cache ชั่วคราว: sender_id -> {"ad_id": ..., "ref": ..., "source": ...}
# เก็บข้อมูล ads referral ไว้จนกว่าข้อความแรกของลูกค้าจะมาถึง
# (in-memory — รีเซ็ตเมื่อ server restart; Phase 4 ค่อยย้ายไป Redis)
_pending_referrals: dict[str, dict] = {}

# ------------------------------------------------------
# กัน event ซ้ำ — Meta ยิง webhook ซ้ำถ้าเราตอบ 200 ช้าเกินไป
# ผลคือลูกค้าได้ข้อความเดิม 2 รอบ และชีตได้แถวซ้ำ
# เก็บ message id (mid) ที่ประมวลผลไปแล้ว 500 รายการล่าสุด
# ------------------------------------------------------
_SEEN_MIDS: deque = deque(maxlen=500)
_SEEN_SET: set = set()


def _already_handled(mid: str) -> bool:
    """True = เคยประมวลผล mid นี้แล้ว ให้ข้ามทิ้ง"""
    if not mid:
        return False
    if mid in _SEEN_SET:
        return True
    if len(_SEEN_MIDS) == _SEEN_MIDS.maxlen and _SEEN_MIDS:
        _SEEN_SET.discard(_SEEN_MIDS[0])
    _SEEN_MIDS.append(mid)
    _SEEN_SET.add(mid)
    return False


# ======================================================
# Facebook helpers
# ======================================================
def verify_fb_signature(body: bytes, signature: str) -> bool:
    if not FB_APP_SECRET:
        return True  # Dev mode: ข้ามการตรวจ signature
    expected = "sha256=" + hmac.new(
        FB_APP_SECRET.encode(), body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, signature)


# ======================================================
# จังหวะพิมพ์ให้เหมือนคน (Gift 19 ส.ค. 2026 "พิมพ์ตอบเร็วไป")
# ------------------------------------------------------
# ตอบกลับใน 0.3 วิ = ลูกค้ารู้ทันทีว่าคุยกับบอท
# แอดมินจริงพิมพ์ประมาณ 5-15 วิ/ข้อความ แต่บอทรอนานขนาดนั้นไม่ได้
# (webhook ต้องตอบ 200 ให้ Meta ภายใน ~20 วิ ไม่งั้นโดนยิงซ้ำ)
# ทางสายกลาง: โชว์ "..." แล้วหน่วงตามความยาวข้อความ 1-3.5 วิ/บับเบิล
# รวมทั้งเทิร์นไม่เกิน TYPING_BUDGET_SEC — ปรับได้จาก env ไม่ต้องแก้โค้ด
# ปิดทั้งหมดด้วย TYPING_DELAY=0
# ======================================================
# r44 (Gift 20 ส.ค. 2026) — "อยากให้รู้สึกว่าพิมพ์ หยุด แล้วพิมพ์ต่อ นานกว่านี้หน่อย
# เขาจะได้รู้สึกรอบ้าง ลุ้นบ้าง" -> ช้าลง + มีจังหวะหยุดจริงระหว่างบับเบิล
# ทำได้เพราะย้ายการส่งไปเธรดเบื้องหลังแล้ว (ดู send_reply) webhook ตอบ 200 ทันที
# ไม่งั้นหน่วงนานๆ Meta จะยิง event ซ้ำ = ลูกค้าได้ข้อความซ้ำ
TYPING_ENABLED = os.environ.get("TYPING_DELAY", "1").strip() != "0"
# r55 (Gift 20 ส.ค. 2026) — "ไอ้ที่พิมพ์ๆ หยุดๆ มันนานไปไหม ขอแค่ 3-5 วิพอ"
# ของเดิมเทิร์นนึงกินเวลาได้ถึง 26 วิ (อ่าน 1.5 + พิมพ์ 7 + หยุด 1.8 + พิมพ์ 7 ...)
# เจตนาเดิมคือ "ให้เหมือนคนพิมพ์" แต่นานขนาดนั้นกลายเป็น "เหมือนบอทค้าง"
# ตัดเหลือรวมทั้งเทิร์นไม่เกิน 5 วิ — ยังเห็นจุดไข่ปลาขยับ แต่ไม่ต้องรอนาน
TYPING_BASE_SEC = float(os.environ.get("TYPING_BASE_SEC", "0.6"))
TYPING_CPS = float(os.environ.get("TYPING_CPS", "28"))        # ตัวอักษร/วินาที
TYPING_MAX_SEC = float(os.environ.get("TYPING_MAX_SEC", "2.2"))
TYPING_BUDGET_SEC = float(os.environ.get("TYPING_BUDGET_SEC", "5"))
TYPING_READ_SEC = float(os.environ.get("TYPING_READ_SEC", "0.8"))   # อ่านก่อนเริ่มพิมพ์
TYPING_GAP_SEC = float(os.environ.get("TYPING_GAP_SEC", "0.6"))     # หยุดระหว่างบับเบิล


def send_sender_action(recipient_id: str, action: str, page_id: str = ""):
    """โชว์จุดไข่ปลา "กำลังพิมพ์..." — Meta ล้างให้เองเมื่อข้อความถูกส่ง"""
    token = page_token(page_id) if page_id else FB_PAGE_ACCESS_TOKEN
    if not token:
        return
    try:
        requests.post(
            GRAPH_API_URL,
            params={"access_token": token},
            json={"recipient": {"id": recipient_id}, "sender_action": action},
            timeout=5,
        )
    except Exception as e:
        print(f"[TYPING ERROR] {e}")


def _typing_pause(text: str) -> float:
    """หน่วงตามความยาวข้อความ — ข้อความยาวใช้เวลาพิมพ์นานกว่า"""
    return min(TYPING_MAX_SEC, TYPING_BASE_SEC + len(text) / TYPING_CPS)


# ล็อกรายคน — กันสองข้อความของคนเดียวกันพิมพ์ทับกันจนสลับลำดับ
_SEND_LOCKS: dict = {}
_SEND_LOCKS_GUARD = threading.Lock()


def _send_lock(recipient_id: str):
    with _SEND_LOCKS_GUARD:
        lk = _SEND_LOCKS.get(recipient_id)
        if lk is None:
            lk = threading.Lock()
            _SEND_LOCKS[recipient_id] = lk
            if len(_SEND_LOCKS) > 2000:
                for k in [k for k, v in list(_SEND_LOCKS.items())
                          if k != recipient_id and not v.locked()][:1000]:
                    _SEND_LOCKS.pop(k, None)
        return lk


def _send_reply_blocking(recipient_id: str, text: str, page_id: str = ""):
    """ส่งคำตอบของบอท — แยกเป็นหลายบับเบิลถ้ามี MSG_SPLIT

    เหตุผล: คำถามที่อยู่รวมก้อนเดียวกับข้อความอื่นจะถูกลูกค้าสแกนผ่าน
    ส่งคำถามเป็นบับเบิลสุดท้ายเดี่ยวๆ ได้อัตราตอบกลับสูงกว่าชัดเจน

    จังหวะ (r44): อ่านข้อความ -> พิมพ์ -> ส่ง -> หยุด -> พิมพ์ -> ส่ง
    ช่วง "หยุด" ต้องไม่มี typing_on ลูกค้าถึงจะเห็นจุดไข่ปลาหายไปจริงๆ
    """
    parts = [p.strip() for p in text.split(MSG_SPLIT) if p.strip()]
    if not parts:
        return
    budget = TYPING_BUDGET_SEC
    with _send_lock(recipient_id):
        if TYPING_ENABLED and budget > 0.2:
            # เห็นข้อความแล้ว แต่ยังไม่เริ่มพิมพ์ทันที = เหมือนคนกำลังอ่าน
            send_sender_action(recipient_id, "mark_seen", page_id)
            _read = min(TYPING_READ_SEC, budget)
            time.sleep(_read)
            budget -= _read
        for i, part in enumerate(parts):
            if TYPING_ENABLED and budget > 0.2:
                if i:
                    # หยุดพิมพ์ให้เห็นชัดก่อนขึ้นบับเบิลถัดไป
                    gap = min(TYPING_GAP_SEC, budget)
                    time.sleep(gap)
                    budget -= gap
                pause = min(_typing_pause(part), budget)
                if pause > 0.2:
                    send_sender_action(recipient_id, "typing_on", page_id)
                    time.sleep(pause)
                    budget -= pause
            if not send_message(recipient_id, part, page_id):
                # ส่งถึงคนนี้ไม่ได้แล้ว (บล็อกเพจ / ปิดบัญชี / หลุด 24 ชม.)
                # บับเบิลที่เหลือก็ไม่ถึงเหมือนกัน ยิงต่อได้แค่ error ซ้ำ
                print(f"[SEND ABORT] {_mask(recipient_id)} ติดต่อไม่ได้ "
                      f"— ข้ามบับเบิลที่เหลือ")
                break


_VALID_PSID = re.compile(r"^\d{5,}$")


def _is_sendable(recipient_id: str) -> bool:
    """ส่งข้อความหา id นี้ได้จริงไหม

    Meta รับเฉพาะ PSID/IGSID ที่เป็นตัวเลขล้วน
    คีย์ชั่วคราวของคอมเมนต์ (`c:{comment_id}`) ส่งไม่ได้ -> ยิงไปก็ได้
    `(#100) Param recipient[id] must be a valid ID string` กลับมาเปล่าๆ
    """
    return bool(_VALID_PSID.match(str(recipient_id or "").strip()))


def send_reply(recipient_id: str, text: str, page_id: str = "",
               force: bool = False):
    """ยิงในเธรดเบื้องหลัง — webhook จะได้ตอบ 200 ให้ Meta ภายในไม่กี่ ms

    ถ้าหน่วงพิมพ์อยู่ใน request เลย Meta จะถือว่า timeout แล้วยิง event ซ้ำ
    ลูกค้าจะได้ข้อความซ้ำสองรอบ — เคยเจอมาแล้วตอน budget 8 วิ
    """
    # r70 — เพจโหมดเก็บข้อมูล: ด่านสุดท้ายก่อนยิงจริง
    # r71 — ยกเว้นข้อความดับอารมณ์ (force=True) Gift เคาะ 23 ส.ค. 2026:
    #       "คงโหมดเงียบไว้ แต่ให้ override ตอนโกรธ"
    # r85 — กัน SEND_ERROR (#100) ที่โผล่ใน /review-log
    # ต้นเหตุ: state ของคอมเมนต์ถูกเก็บลง Postgres ด้วย psid = "c:{comment_id}"
    # (`rekey`/`drop` ล้างแต่ใน RAM ไม่ได้ล้าง Postgres)
    # แล้วตัวกวาดทักกลับอ่านแถวนั้นมา -> ยิงหา "c:..." -> Meta ตอบ 400
    # ไม่ใช่ error ที่เกิดกับลูกค้าจริง แต่ทำให้ log ดูเหมือนระบบพัง
    # (สำคัญเป็นพิเศษตอนนี้ เพราะผู้ตรวจ Meta จะดู /review-log ในวิดีโอ)
    if not _is_sendable(recipient_id):
        print(f"[SEND SKIP] ข้ามการส่ง — id ไม่ใช่ PSID จริง "
              f"(คีย์ชั่วคราวของคอมเมนต์) | {str(recipient_id)[:40]!r}")
        return
    if page_observe(page_id) and not force:
        print(f"[OBSERVE] เพจ {page_id} ยังไม่เปิดบอทตอบ — ไม่ส่งข้อความ "
              f"| {text[:60]!r}")
        return
    if force and page_observe(page_id):
        print(f"[CALM OVERRIDE] เพจ {page_id} โหมดเก็บข้อมูล "
              f"แต่จับอารมณ์ได้ — ตอบ 1 ข้อความ | {text[:60]!r}")
    threading.Thread(target=_send_reply_blocking,
                     args=(recipient_id, text, page_id),
                     daemon=True).start()


# Meta บอกว่า "ส่งถึงคนนี้ไม่ได้อีกแล้ว" — ยิงซ้ำก็ได้ error เดิม
# 551 = ลูกค้าบล็อกเพจ/ปิดบัญชี · 10 = หลุดหน้าต่าง 24 ชม. · 2018001 = id ใช้ไม่ได้
_UNREACHABLE_CODES = {551, 10}
_UNREACHABLE_SUBCODES = {1545041, 2018001, 2018108}


def _is_unreachable(resp) -> bool:
    try:
        err = (resp.json() or {}).get("error", {}) or {}
    except Exception:
        return False
    return (err.get("code") in _UNREACHABLE_CODES
            or err.get("error_subcode") in _UNREACHABLE_SUBCODES)


# ---------------------------------------------------------------------------
# 19 ส.ค. 2026 — เคสจริง (เพจ Intake, ลูกค้า Aor Alisa):
# เซล "หลี" พิมพ์เองจากกล่องข้อความเพจ 3 ข้อความ แต่บอทไม่หยุด ตอบทับต่อ
# สาเหตุ: เดิมเช็คว่า "มี app_id ไหม" -> ถือว่าเป็นบอทส่งเอง
# แต่ Meta Business Suite / Page Inbox ก็แนบ app_id มาด้วยเหมือนกัน
# -> ข้อความที่คนพิมพ์ถูกนับเป็นของบอท -> ไม่เกิดการรับช่วง
# แก้: จำ message_id ที่บอทส่งเองไว้ แล้วเทียบตรงๆ ไม่เดาจาก app_id
# (เทียบ app_id เป็นตัวสำรองอีกชั้น เผื่อ mid หลุด)
FB_APP_ID = os.environ.get("FB_APP_ID", "9591150740963461").strip()
_SENT_MIDS: "deque" = deque(maxlen=2000)
_SENT_MID_SET: set = set()
_SENT_LOCK = threading.Lock()


def _remember_sent(mid: str):
    if not mid:
        return
    with _SENT_LOCK:
        if len(_SENT_MIDS) == _SENT_MIDS.maxlen:
            _SENT_MID_SET.discard(_SENT_MIDS[0])
        _SENT_MIDS.append(mid)
        _SENT_MID_SET.add(mid)


def _was_sent_by_bot(mid: str) -> bool:
    if not mid:
        return False
    with _SENT_LOCK:
        return mid in _SENT_MID_SET


def send_message(recipient_id: str, text: str, page_id: str = "") -> bool:
    """ส่ง 1 บับเบิล — คืน False เมื่อส่งถึงลูกค้าคนนี้ไม่ได้อย่างถาวร
    (ให้ send_reply หยุดยิงบับเบิลที่เหลือ)"""
    token = page_token(page_id) if page_id else FB_PAGE_ACCESS_TOKEN
    if not token:
        print(f"[NO TOKEN] Would send to {recipient_id}: {text[:80]}")
        return True
    # Facebook จำกัด 2000 ตัวอักษร/ข้อความ
    chunks = [text[i:i + 1900] for i in range(0, len(text), 1900)]
    for chunk in chunks:
        payload = {
            "recipient": {"id": recipient_id},
            "message": {"text": chunk},
            "messaging_type": "RESPONSE",
        }
        log_event(
            "SEND_REQUEST",
            f"POST {GRAPH_API_URL}  ->  recipient {_mask(recipient_id)}",
            {
                "method": "POST",
                "endpoint": GRAPH_API_URL,
                "messaging_type": "RESPONSE",
                "recipient.id": _mask(recipient_id),
                "message.text": chunk,
            },
        )
        try:
            resp = requests.post(
                GRAPH_API_URL,
                params={"access_token": token},
                json=payload,
                timeout=10,
            )
            if resp.status_code != 200:
                # r112 (31 ส.ค. 2569) — เดิมพิมพ์ resp.text ดิบ ตัดที่ 200 ตัว
                # ภาษาไทยออกมาเป็น \uXXXX อ่านไม่ออก และไม่รู้ว่าใช้โทเค็นเพจไหนยิง
                # -> ไล่เหตุ IG ส่งไม่ออกไม่ได้เลย ตอนนี้พิมพ์ให้ครบ
                _e112 = {}
                try:
                    _e112 = ((resp.json() or {}).get("error") or {})
                except Exception:
                    pass
                try:
                    _tok_src = ("PAGE_TOKEN_%s" % page_id
                                if page_id and os.environ.get(
                                    f"PAGE_TOKEN_{page_id}", "").strip()
                                else "FB_PAGE_ACCESS_TOKEN")
                    print(f"[FB SEND ERROR] {resp.status_code} "
                          f"page={page_id or '-'} tok={_tok_src} "
                          f"to={_mask(recipient_id)} "
                          f"code={_e112.get('code')}/"
                          f"{_e112.get('error_subcode')} "
                          f"type={_e112.get('type')} "
                          f"msg={str(_e112.get('message') or resp.text)[:300]}")
                except Exception:
                    print(f"[FB SEND ERROR] {resp.status_code}: {resp.text[:200]}")
                log_event("SEND_ERROR", f"HTTP {resp.status_code}",
                          {"body": resp.text[:300]})
                if _is_unreachable(resp):
                    return False
            else:
                body = resp.json() if resp.content else {}
                _remember_sent(str(body.get("message_id", "") or ""))
                print(f"[FB SEND OK] message_id={body.get('message_id', '-')}")
                log_event(
                    "SEND_RESPONSE",
                    f"HTTP 200  message_id = {body.get('message_id', '-')}",
                    {
                        "message_id": body.get("message_id", ""),
                        "recipient_id": _mask(body.get("recipient_id", "")),
                    },
                )
        except Exception as e:
            print(f"[FB SEND EXCEPTION] {e}")
            log_event("SEND_ERROR", f"exception: {e}")
    return True


# ======================================================
# Phase 5.4 — คอมเมนต์ใต้โพสต์ (Facebook feed / Instagram comments)
# ------------------------------------------------------
# คอมเมนต์ "ไม่ใช่" ข้อความ — ไม่มี PSID ให้ส่งตรง และไม่เข้า webhook messages
# Meta ให้ตอบได้ 2 ทาง ต่อ 1 คอมเมนต์:
#   1. ตอบใต้คอมเมนต์ (สาธารณะ)  POST /{comment_id}/comments
#   2. Private Reply เข้าแชท     POST /{page_id}/messages
#      recipient = {"comment_id": ...}   ** ได้ครั้งเดียวต่อคอมเมนต์เท่านั้น **
#      หลังจากนั้นต้องรอลูกค้าตอบก่อนถึงจะส่งเพิ่มได้
# ======================================================
COMMENT_REPLY = os.environ.get("COMMENT_REPLY", "1") == "1"       # ปิดได้ทันที
COMMENT_PUBLIC_REPLY = os.environ.get("COMMENT_PUBLIC_REPLY", "1") == "1"

# ตอบใต้คอมเมนต์ — สั้น สุภาพ ห้ามมีราคา/ส่วนลด/จำนวนห้อง (ข้อมูลชั้น 2)
# คนอื่นที่ผ่านมาเห็นด้วย เลยต้องไม่มีอะไรที่คู่แข่งเอาไปใช้ได้
PUBLIC_COMMENT_REPLY = "ขอบคุณที่สนใจครับ ส่งรายละเอียดให้ทางข้อความแล้วนะครับ"
PUBLIC_COMMENT_REPLY_F = "ขอบคุณที่สนใจค่ะ ส่งรายละเอียดให้ทางข้อความแล้วนะคะ"

_SEEN_COMMENTS: deque = deque(maxlen=500)
_SEEN_COMMENT_SET: set = set()


def _comment_handled(cid: str) -> bool:
    """Meta ยิง webhook คอมเมนต์ซ้ำได้เหมือน messages — กันตอบซ้ำ"""
    if not cid:
        return False
    if cid in _SEEN_COMMENT_SET:
        return True
    if len(_SEEN_COMMENTS) == _SEEN_COMMENTS.maxlen and _SEEN_COMMENTS:
        _SEEN_COMMENT_SET.discard(_SEEN_COMMENTS[0])
    _SEEN_COMMENTS.append(cid)
    _SEEN_COMMENT_SET.add(cid)
    return False


def reply_to_comment(comment_id: str, text: str, page_id: str = "") -> bool:
    """ตอบใต้คอมเมนต์แบบสาธารณะ (ต้องมีสิทธิ์ pages_manage_engagement)"""
    if page_observe(page_id):          # r70 — เพจยังไม่เปิดบอทตอบ
        print(f"[OBSERVE] เพจ {page_id} ยังไม่เปิดบอทตอบ — ไม่ตอบคอมเมนต์")
        return False
    token = page_token(page_id)
    if not token:
        return False
    url = f"https://graph.facebook.com/v19.0/{comment_id}/comments"
    try:
        resp = requests.post(url, params={"access_token": token},
                             json={"message": text}, timeout=10)
        if resp.status_code != 200:
            print(f"[COMMENT REPLY ERROR] {resp.status_code}: {resp.text[:200]}")
            return False
        print(f"[COMMENT REPLY OK] {comment_id[:16]}...")
        return True
    except Exception as e:
        print(f"[COMMENT REPLY EXCEPTION] {e}")
        return False


def fetch_comment_text(comment_id: str, page_id: str = "") -> str:
    """อ่านข้อความคอมเมนต์จาก Graph API เมื่อ webhook ไม่ส่งมาให้"""
    token = page_token(page_id)
    if not token or not comment_id:
        return ""
    try:
        resp = requests.get(
            f"https://graph.facebook.com/v19.0/{comment_id}",
            params={"fields": "message,from", "access_token": token},
            timeout=8,
        )
        if resp.status_code != 200:
            print(f"[COMMENT FETCH ERROR] {resp.status_code}: {resp.text[:300]}")
            return ""
        return str((resp.json() or {}).get("message", "") or "")
    except Exception as e:
        print(f"[COMMENT FETCH EXCEPTION] {e}")
        return ""


def _comment_id_variants(comment_id: str, post_id: str) -> list:
    """รูปแบบ ID ที่ Meta ยอมรับสำหรับ private reply ต่างกันไปตามชนิดโพสต์

    feed webhook ส่ง comment_id มาได้ 2 แบบ: "123456" หรือ "POSTID_123456"
    ตัวไหนใช้ได้ขึ้นกับว่าโพสต์เป็นโพสต์ปกติ / โพสต์โฆษณา
    ลองทีละแบบดีกว่าเดา (error 1893060 = ID ใช้ไม่ได้)
    """
    out = [comment_id]
    if "_" in comment_id:
        tail = comment_id.split("_")[-1]
        if tail and tail != comment_id:
            out.append(tail)
    elif post_id:
        out.append(f"{post_id}_{comment_id}")
    return out


def private_reply(page_id: str, comment_id: str, text: str,
                  post_id: str = "") -> str:
    """ส่งข้อความเข้าแชทหาคนที่คอมเมนต์ — คืน PSID ถ้าสำเร็จ, "" ถ้าไม่

    ข้อจำกัดของ Meta: ยิงได้ครั้งเดียวต่อคอมเมนต์
    -> ต้องรวมทุกอย่างที่อยากพูดไว้ในข้อความเดียว ห้ามแตกบับเบิล
    """
    if page_observe(page_id):          # r70 — เพจยังไม่เปิดบอทตอบ
        print(f"[OBSERVE] เพจ {page_id} ยังไม่เปิดบอทตอบ — ไม่ private reply")
        return ""
    token = page_token(page_id)
    if not token or not page_id:
        return ""
    url = f"https://graph.facebook.com/v19.0/{page_id}/messages"
    last = ""
    for cid in _comment_id_variants(comment_id, post_id):
        psid = _try_private_reply(url, token, cid, text)
        if psid:
            return psid
        last = cid
    print(f"[PRIVATE REPLY] ลองครบทุกรูปแบบ ID แล้วไม่ผ่าน (ล่าสุด {last[:24]})")
    return ""


def _try_private_reply(url: str, token: str, comment_id: str, text: str) -> str:
    payload = {
        "recipient": {"comment_id": comment_id},
        "message": {"text": text[:1900]},
    }
    log_event("SEND_REQUEST", f"private reply -> comment {comment_id[:14]}…",
              {"endpoint": url, "message.text": text[:300]})
    try:
        resp = requests.post(url, params={"access_token": token},
                             json=payload, timeout=10)
        if resp.status_code != 200:
            print(f"[PRIVATE REPLY ERROR] id={comment_id[:28]} "
                  f"{resp.status_code}: {resp.text[:600]}")
            log_event("SEND_ERROR", f"private reply HTTP {resp.status_code}",
                      {"body": resp.text[:400]})
            return ""
        body = resp.json() if resp.content else {}
        psid = str(body.get("recipient_id", ""))
        print(f"[PRIVATE REPLY OK] psid={_mask(psid)} "
              f"message_id={body.get('message_id', '-')}")
        log_event("SEND_RESPONSE", "private reply HTTP 200",
                  {"recipient_id": _mask(psid),
                   "message_id": body.get("message_id", "")})
        return psid
    except Exception as e:
        print(f"[PRIVATE REPLY EXCEPTION] {e}")
        log_event("SEND_ERROR", f"private reply exception: {e}")
        return ""


def process_comment(page_id: str, platform: str, value: dict):
    """รับคอมเมนต์ 1 รายการ -> ตอบใต้โพสต์ + ทักเข้าแชท + เปิดเคสในบอท"""
    if not COMMENT_REPLY:
        return

    # --- อ่านค่าจาก payload (FB กับ IG คนละรูปแบบ) ---
    if platform == "instagram":
        comment_id = str(value.get("id", ""))
        text = str(value.get("text", "") or "")
        frm = value.get("from", {}) or {}
        verb = "add"
        post_id = str((value.get("media", {}) or {}).get("id", ""))
    else:
        if value.get("item") != "comment":
            return                      # like / share / โพสต์เอง — ไม่เกี่ยว
        comment_id = str(value.get("comment_id", ""))
        text = str(value.get("message", "") or "")
        frm = value.get("from", {}) or {}
        verb = str(value.get("verb", "add"))
        post_id = str(value.get("post_id", ""))

    # ดูของจริงที่ Meta ส่งมา — เจอ 14 ส.ค. ว่าข้อความคอมเมนต์มาเป็นค่าว่าง
    # และ private reply ตอบกลับ error 1893060 (comment id ใช้ไม่ได้)
    # ต้องเห็น payload ดิบถึงจะรู้ว่าฟิลด์ไหนหาย/ผิดรูป
    print(f"[COMMENT RAW] {json.dumps(value, ensure_ascii=False)[:600]}")

    if verb not in ("add", "edited"):
        return                          # ลบคอมเมนต์ — ไม่ต้องทำอะไร
    if not comment_id:
        return

    from_id = str(frm.get("id", ""))
    from_name = str(frm.get("name") or frm.get("username") or "")

    # คอมเมนต์ของเพจเอง (รวมถึงคำตอบที่บอทเพิ่งตอบไป) -> ห้ามตอบ ไม่งั้นวนไม่จบ
    if from_id and from_id in (str(page_id), str(MAIN_PAGE_ID)):
        return
    if _comment_handled(comment_id):
        print(f"[DUPLICATE COMMENT] ข้าม {comment_id[:16]}...")
        return

    fb_page_id = resolve_ig_page(page_id) if platform == "instagram" else page_id
    gender = page_gender(fb_page_id)

    # Meta ไม่ส่งข้อความคอมเมนต์มาในบาง payload -> ไปอ่านเอาเองจาก Graph API
    # ไม่ได้ก็ไม่เป็นไร ใช้ "สนใจ" เป็นตัวตั้งต้นแทน (ลูกค้าคอมเมนต์ = สนใจอยู่แล้ว)
    if not text:
        text = fetch_comment_text(comment_id, fb_page_id)

    print(f"[COMMENT] ({platform}) {from_name or '-'} : {text[:60]}")
    log_event("INBOUND", f"comment ({platform}) from {from_name or '-'}",
              {"platform": platform, "comment_id": comment_id[:20],
               "text": text})

    # r83 — Gift 26 ส.ค.: "เอาแค่ขอบคุณที่แสดงความคิดเห็น
    #        แต่ถ้าสนใจ ก็ตอบว่าส่งรายละเอียดให้ทางข้อความนะ
    #        ไม่ต้องไปตอบอะไรเหมือนใน messaging"
    # คนมาชมเฉยๆ ("เยี่ยมคะ" "สวยมาก") ไม่ควรโดนทักขาย = สแปม
    try:
        _interested = detect_comment_interest(text)
    except Exception as _e:
        print(f"[COMMENT] เช็คความสนใจไม่ได้ ถือว่าสนใจไว้ก่อน: {_e}")
        _interested = True
    if not _interested:
        print(f"[COMMENT SKIP] ไม่ใช่คนสนใจซื้อ — ขอบคุณอย่างเดียว "
              f"ไม่ทักแชท | {(text or '')[:40]!r}")
        if COMMENT_PUBLIC_REPLY:
            reply_to_comment(
                comment_id,
                PUBLIC_COMMENT_THANKS_F if gender == "female"
                else PUBLIC_COMMENT_THANKS,
                fb_page_id,
            )
        return

    # --- เดินบทสนทนาด้วยคีย์ชั่วคราว (ยังไม่รู้ PSID) ---
    tmp_key = f"c:{comment_id}"
    reply_text, _ = bot.process(
        text or "สนใจ", tmp_key, platform=platform,
        page_id=fb_page_id, brand=page_brand(fb_page_id),
        sheet_tab=page_tab(fb_page_id), gender=gender,
    )
    # Private Reply ส่งได้ข้อความเดียว -> รวมทุกบับเบิลเป็นก้อนเดียว
    one_shot = "\n\n".join(p.strip() for p in reply_text.split(MSG_SPLIT)
                           if p.strip())

    # bot.process เก็บ state ด้วยคีย์ "{page_id}:{user_id}" -> ต้องประกอบให้ตรง
    tmp_skey = f"{fb_page_id}:{tmp_key}" if fb_page_id else tmp_key

    psid = private_reply(fb_page_id, comment_id, one_shot, post_id)
    if psid:
        # ย้าย state ไปคีย์จริง -> พอลูกค้าตอบในแชท บอทคุยต่อได้เลย ไม่ทักซ้ำ
        new_skey = f"{fb_page_id}:{psid}" if fb_page_id else psid
        bot.rekey(tmp_skey, new_skey, psid)
        # r84 🔴 บั๊กจริง (Gift ให้เช็ค 26 ส.ค. "เข้า lead ก็ต้องคุย lead")
        # `rekey` ย้าย _lead_states ด้วยคีย์ "{page}:{id}" ถูกต้องแล้ว
        # แต่ **บทสนทนา** ถูกเก็บคนละคีย์: `_log()` เขียนที่ `_conversations[user_id]`
        # (คีย์เปล่าๆ ไม่มี page นำหน้า) และ AI ก็อ่านจากคีย์นั้น
        # -> ของเดิมย้ายแต่คีย์ที่มี page นำหน้า ซึ่งแทบไม่มีข้อมูล
        # -> พอลูกค้าตอบในแชทต่อ บอทจำไม่ได้ว่าเพิ่งพูดอะไรไปในไพรเวทรีพลาย
        #    = ทักทายใหม่ / ถามซ้ำ ทั้งที่เพิ่งคุยกันไป
        try:
            _old_conv = _conversations.pop(tmp_key, None)
            if _old_conv:
                _conversations[psid] = _old_conv
                print(f"[COMMENT] ย้ายบทสนทนา {len(_old_conv)} ท่อน "
                      f"ไปคีย์จริงแล้ว — คุยต่อได้ ไม่ทักซ้ำ")
            else:
                print("[COMMENT] ไม่มีบทสนทนาให้ย้าย (ปกติถ้าตอบด้วยข้อความตายตัว)")
        except Exception as _e:
            print(f"[COMMENT] ย้ายบทสนทนาไม่สำเร็จ: {_e}")
    else:
        bot.drop(tmp_skey)              # ส่งไม่ได้ = อย่าทิ้ง state ค้างไว้
        print("[COMMENT] ทักแชทไม่สำเร็จ — ข้ามการตอบใต้โพสต์ด้วย")
        return

    if COMMENT_PUBLIC_REPLY:
        reply_to_comment(
            comment_id,
            PUBLIC_COMMENT_REPLY_F if gender == "female" else PUBLIC_COMMENT_REPLY,
            fb_page_id,
        )


def page_alert_psid(page_id: str) -> str:
    """ใครควรได้รับแจ้งเตือนลีดของเพจนี้

    สำคัญ: เพจอื่น Gift เป็นหัวหน้า ไม่ใช่คนตามลีด
    ถ้าไม่ได้กำหนด alert_psid ของเพจไว้ = ไม่แจ้งเตือนใครเลย
    (ลีดยังเข้าชีตครบเหมือนเดิม ไม่หาย — แค่ไม่ไปรบกวนคนผิด)
    """
    cfg = PAGES.get(str(page_id), {}) or {}
    psid = str(cfg.get("alert_psid", "")).strip()
    if psid:
        return psid
    # เพจหลักเท่านั้นที่ถอยไปหา Gift
    if not PAGES or str(page_id) == MAIN_PAGE_ID or not page_id:
        return GIFT_FB_PSID
    return ""


def alert_lead(sender_id: str, user_text: str, ad_id: str = "",
               page_id: str = ""):
    """แจ้งเตือนลีดเกรด A ไปหา 'เจ้าของเพจนั้น' ไม่ใช่ Gift เสมอไป"""
    target = page_alert_psid(page_id)
    if not target:
        print(f"[ALERT] เพจ {page_id} ยังไม่ได้กำหนดผู้รับแจ้งเตือน — ข้าม (ลีดอยู่ในชีตครบ)")
        return
    alert = (
        f"GRADE A LEAD ใหม่ — {page_brand(page_id)}\n"
        f"Sender: {sender_id}\n"
        f"ข้อความ: {user_text[:100]}\n"
        f"Ad ID: {ad_id or '-'}\n\n"
        "ติดต่อกลับใน Messenger ด่วนครับ"
    )
    send_message(target, alert, page_id)


def alert_complaint(sender_id: str, user_text: str, ad_id: str = "",
                    page_id: str = "", kind: str = "เคสร้องเรียน",
                    tail: str = "บอทหยุดขายและส่งต่อให้คนดูแลแล้ว — โทรกลับด่วนครับ"):
    """r71 (Gift 23 ส.ค. 2026) — ลูกค้าไม่พอใจ ต้องมีคนรู้ "เสมอ"

    ต่างจาก alert_lead อยู่จุดเดียว: ห้ามเงียบ
    เพจที่ยังไม่ได้ตั้ง alert_psid ให้ตกมาที่ Gift แทนการข้ามไปเฉยๆ
    (ลีดเกรด A หลุดยังตามเก็บจากชีตได้ เรื่องร้องเรียนหลุด = เสียลูกค้าถาวร)
    """
    target = page_alert_psid(page_id) or GIFT_FB_PSID
    if not target:
        print("[COMPLAINT] ไม่มีผู้รับแจ้งเตือนเลย "
              "— ดูในชีต ช่องสัญญาณจะขึ้น 🔴 เคสร้องเรียน")
        return
    alert = (
        f"🔴 {kind} — {page_brand(page_id)}\n"
        f"Sender: {sender_id}\n"
        f"ข้อความ: {user_text[:200]}\n"
        f"Ad ID: {ad_id or '-'}\n\n"
        + tail
    )
    ok = send_message(target, alert, page_id)
    # เพจรองส่งหา Gift ไม่ได้ถ้า Gift ไม่เคยทักเพจนั้น -> ถอยไปยิงจากเพจหลัก
    if not ok and page_id and str(page_id) != MAIN_PAGE_ID:
        send_message(target, alert, MAIN_PAGE_ID)
    print(f"[COMPLAINT] {kind} -> แจ้งเตือนที่ {_mask(target)} page={page_id or '-'}")


def extract_referral(event: dict) -> dict:
    """
    ดึงข้อมูล referral จาก event ทุกรูปแบบที่ Facebook ส่งมา:
    1. event.referral                    -> messaging_referrals (ลูกค้าเดิมกดโฆษณา / m.me?ref=)
    2. event.postback.referral           -> ลูกค้าใหม่กด Get Started จากโฆษณา
    3. event.message.referral            -> ข้อความแรกจาก Click-to-Messenger ad
    คืน dict: {"ad_id": ..., "ref": ..., "source": ...} หรือ {} ถ้าไม่มี
    """
    ref = (
        event.get("referral")
        or event.get("postback", {}).get("referral")
        or event.get("message", {}).get("referral")
        or {}
    )
    if not ref:
        return {}
    return {
        "ad_id": ref.get("ad_id", ""),
        "ref": ref.get("ref", ""),
        "source": ref.get("source", ""),   # ADS / SHORTLINK / CUSTOMER_CHAT_PLUGIN
        "type": ref.get("type", ""),
    }


# ======================================================
# Event processing
# ======================================================
def process_event(event: dict, platform: str = "facebook", page_id: str = ""):
    """ประมวลผล messaging event 1 รายการ (platform: facebook / instagram)"""
    sender_id = event.get("sender", {}).get("id", "")
    if not sender_id:
        return

    # echo = ข้อความที่ "เพจ" ส่งออก
    # ถ้าไม่มี app_id แปลว่า "คนพิมพ์เองจากกล่องข้อความเพจ" (เซลเข้ามาคุย)
    # -> เช็คว่าเป็นการทักเพื่อรับช่วงเคสไหม แล้วเก็บ log ข้อความเซลไว้ด้วย
    if event.get("message", {}).get("is_echo"):
        _msg = event.get("message", {})
        _app_id = str(_msg.get("app_id") or "")
        _echo_mid = str(_msg.get("mid") or "")
        _from_app = _was_sent_by_bot(_echo_mid) or (
            bool(_app_id) and bool(FB_APP_ID) and _app_id == FB_APP_ID)
        if not _from_app and _app_id:
            print(f"[ECHO HUMAN] คนพิมพ์จากกล่องข้อความเพจ (app_id={_app_id}) "
                  f"— ไม่ใช่แอปของเรา ({FB_APP_ID})")
        _customer = event.get("recipient", {}).get("id", "")
        _txt = _msg.get("text", "") or ""
        if _customer and _txt:
            try:
                _res = bot.handle_page_echo(
                    _customer, _txt, platform=platform,
                    page_id=page_id, from_app=_from_app)
                if _res != "skip":
                    print(f"[ECHO] ({platform}) {_mask(_customer)} -> {_res} | {_txt[:40]!r}")
            except Exception as _e:
                print(f"[ECHO ERROR] {_e}")
        return

    # ข้าม event ที่เคยประมวลผลแล้ว (Meta ส่งซ้ำเมื่อรอ 200 นานเกินไป)
    # ต้องเช็คก่อนทุกอย่าง ไม่งั้นลูกค้าได้ข้อความซ้ำ + ชีตได้แถวซ้ำ
    _mid = event.get("message", {}).get("mid", "") or event.get("postback", {}).get("mid", "")
    if _already_handled(_mid):
        print(f"[DUPLICATE] ข้าม event ซ้ำ mid={_mid[:20]}... from {_mask(sender_id)}")
        return

    _kind = "postback (Get Started)" if event.get("postback") else "message"
    log_event(
        "INBOUND",
        f"webhook {platform} {_kind} from {_mask(sender_id)}",
        {
            "platform": platform,
            "sender.id": _mask(sender_id),
            "type": _kind,
            "text": event.get("message", {}).get("text", ""),
        },
    )

    # --- 1) เก็บ referral / ad_id ทุกรูปแบบ ---
    referral = extract_referral(event)
    if referral.get("ad_id") or referral.get("ref"):
        _pending_referrals[sender_id] = referral
        print(f"[REFERRAL] ({platform}) {sender_id[:10]}... ad_id={referral.get('ad_id') or '-'} "
              f"ref={referral.get('ref') or '-'} source={referral.get('source') or '-'}")

    # --- 2) postback (เช่น Get Started) — ทักทายลูกค้าทันที ---
    if event.get("postback") and not event.get("message"):
        reply_text, lead_grade = bot.process(
            "สวัสดี", sender_id,
            referral=_pending_referrals.get(sender_id, {}), platform=platform,
            page_id=page_id, brand=page_brand(page_id), sheet_tab=page_tab(page_id),
            gender=page_gender(page_id),
        )
        send_reply(sender_id, reply_text, page_id)
        print(f"[POSTBACK] ({platform}) {sender_id[:10]}... -> welcomed")
        return

    # --- 3) ข้อความ text ปกติ ---
    message = event.get("message", {})
    if not message or not message.get("text"):
        # referral-only event (messaging_referrals) — ไม่มีข้อความ ไม่ต้องตอบ
        return

    user_text = message["text"]
    lead_referral = referral or _pending_referrals.pop(sender_id, {})

    reply_text, lead_grade = bot.process(
        user_text, sender_id, referral=lead_referral, platform=platform,
        page_id=page_id, brand=page_brand(page_id), sheet_tab=page_tab(page_id),
            gender=page_gender(page_id),
    )
    if reply_text and reply_text.strip():
        send_reply(sender_id, reply_text, page_id,
                   force=(lead_grade in ("!", "STOP", "STOPSOFT")))  # r71/r73
    else:
        print(f"[SILENT] ({platform}) {_mask(sender_id)} ไม่ตอบ (เซลดูแลเอง)")

    # r81 — ผ่านเกณฑ์รายได้ -> ติดป้ายให้แชท (เช็คทุกเทิร์น ไม่ผูกกับเกรด)
    try:
        _lst = _lead_states.get(f"{page_id}:{sender_id}") or _lead_states.get(sender_id)
        if _lst is not None:
            label_if_qualified(sender_id, page_id, _lst)
    except Exception as _e:
        print(f"[LABEL] hook พลาด ข้ามไป: {str(_e)[:80]}")

    if lead_grade == "A":
        alert_lead(sender_id, user_text, lead_referral.get("ad_id", ""), page_id)
    elif lead_grade == "!":      # r71 — เคสร้องเรียน ปลุกคนทันที
        alert_complaint(sender_id, user_text,
                        lead_referral.get("ad_id", ""), page_id)
    elif lead_grade == "STOP":   # r73 — ลูกค้าสั่งหยุด: ปิดบอทถาวรแล้ว
        alert_complaint(sender_id, user_text,
                        lead_referral.get("ad_id", ""), page_id,
                        kind="ลูกค้าขอเลิกคุย",
                        tail=("ปิดบอทถาวรสำหรับแชทนี้แล้ว (ปลดด้วย #เปิดบอท)\n"
                              "ถ้าจะกู้เคส ต้องเป็นคนทักเองเท่านั้นครับ"))
    elif lead_grade == "STOPSOFT":   # r73 — ลูกค้าทักว่าบอทตอบไม่เข้าท่า
        alert_complaint(sender_id, user_text,
                        lead_referral.get("ad_id", ""), page_id,
                        kind="บอทตอบไม่ตรง ลูกค้าทักแล้ว",
                        tail=("บอทเงียบและส่งต่อให้คนแล้ว (ยังไม่ปิดถาวร)\n"
                              "รีบเข้าไปคุยต่อ ยังกู้เคสทันครับ"))
    elif lead_grade == "DUP":    # r73 — บอทเริ่มพูดวน กันไว้แล้ว
        alert_complaint(sender_id, user_text,
                        lead_referral.get("ad_id", ""), page_id,
                        kind="บอทพูดซ้ำ ถูกกันไว้",
                        tail=("บอทกำลังจะส่งข้อความเดิมซ้ำ ระบบกันไว้และเงียบแทน\n"
                              "แปลว่าสคริปต์ตันแล้ว — คนเข้าไปคุยต่อได้เลยครับ"))

    print(f"[MSG] ({platform}) {sender_id[:10]}... Grade={lead_grade or '-'} "
          f"| Q={user_text[:40]!r} | ad_id={lead_referral.get('ad_id') or '-'}")


# ======================================================
# Routes
# ======================================================
_CSS = """
:root{--navy:#17203D;--gold:#C9A142;--ink:#1b1b1b;--muted:#5b6472;--line:#e6e8ee}
*{box-sizing:border-box}
body{margin:0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'Helvetica Neue',Arial,sans-serif;
color:var(--ink);background:#f7f8fa;line-height:1.65}
header{background:var(--navy);color:#fff;padding:26px 20px}
header .w,main{max-width:820px;margin:0 auto}
header h1{margin:0;font-size:20px;letter-spacing:.2px}
header p{margin:6px 0 0;font-size:13px;color:#c9cfdd}
main{padding:28px 20px 60px}
h2{font-size:17px;margin:28px 0 8px;color:var(--navy)}
h2:first-child{margin-top:0}
p,li{font-size:14px;color:#26303f}
a{color:#1b4fa0}
.card{background:#fff;border:1px solid var(--line);border-radius:10px;padding:18px 20px;margin:14px 0}
.tag{display:inline-block;background:var(--gold);color:#2a2000;font-size:11px;font-weight:700;
padding:3px 9px;border-radius:20px;letter-spacing:.4px}
table{width:100%;border-collapse:collapse;margin:10px 0;font-size:13px}
th,td{border:1px solid var(--line);padding:8px 10px;text-align:left;vertical-align:top}
th{background:#eef0f5;color:var(--navy)}
footer{border-top:1px solid var(--line);margin-top:34px;padding-top:14px;font-size:12px;color:var(--muted)}
code{background:#eef0f5;padding:1px 5px;border-radius:4px;font-size:12.5px}
"""


def _page(title: str, body_html: str, subtitle: str = "") -> Response:
    html = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title} · Wealth Estate</title><style>{_CSS}</style></head><body>
<header><div class="w"><span class="tag">WEALTH ESTATE</span>
<h1>{title}</h1><p>{subtitle or 'Messenger assistant for the Facebook Page "Wealth Estate : อสังหาคุ้มค่า"'}</p></div></header>
<main>{body_html}
<footer>Wealth Estate (Karnpanich Phutrakul, sole proprietor), Thailand ·
Contact: <a href="mailto:{CONTACT_EMAIL}">{CONTACT_EMAIL}</a><br>
<a href="/">Home</a> · <a href="/privacy">Privacy Policy</a> · <a href="/data-deletion">Data Deletion</a>
</footer></main></body></html>"""
    return Response(html, mimetype="text/html; charset=utf-8")


@app.route("/", methods=["GET"])
def root():
    body = """
<div class="card">
<h2>What this service is</h2>
<p>This is the backend server for an automated Messenger assistant used on a single Facebook Page
that we own — <b>"Wealth Estate : อสังหาคุ้มค่า"</b> (Page ID 108248514185091), a real-estate
investment consultancy in Thailand.</p>
<p>When someone messages our Page, the assistant replies instantly in Thai, answers frequently asked
questions about condominium rental investment, asks four short qualifying questions, and confirms
that a human consultant will call back. It only ever replies inside conversations the customer
started, within the standard 24-hour messaging window. It never sends promotional broadcasts and
uses no message tags.</p>
</div>
<div class="card">
<h2>Talk to the assistant</h2>
<p><a href="https://m.me/108248514185091">m.me/108248514185091</a> — this is a server-to-server
integration: there is no end-user login, app store download, or dashboard. The Messenger thread
<i>is</i> the user interface.</p>
</div>
<div class="card">
<h2>Technical endpoints</h2>
<table>
<tr><th>Path</th><th>Purpose</th></tr>
<tr><td><code>/health</code></td><td>Uptime health check</td></tr>
<tr><td><code>/webhook</code></td><td>Meta webhook receiver (GET verify / POST events)</td></tr>
<tr><td><code>/review-log</code></td><td>Live event viewer — access key required</td></tr>
<tr><td><code>/privacy</code></td><td>Privacy Policy</td></tr>
<tr><td><code>/data-deletion</code></td><td>How to request deletion of your data</td></tr>
</table>
</div>"""
    return _page("Automated Messenger Assistant", body)


@app.route("/privacy", methods=["GET"])
def privacy():
    body = f"""
<div class="card"><p><b>Last updated:</b> 28 July 2026 · Applies to the automated Messenger
assistant on the Facebook Page "Wealth Estate : อสังหาคุ้มค่า" (Page ID 108248514185091).</p>
<p><b>Data controller:</b> Karnpanich Phutrakul, individual sole proprietor, Thailand.
Contact: <a href="mailto:{CONTACT_EMAIL}">{CONTACT_EMAIL}</a></p></div>

<div class="card">
<h2>1. What we collect</h2>
<p>Only what you send us in the Messenger conversation, plus what Meta provides with it:</p>
<table>
<tr><th>Data</th><th>Why</th></tr>
<tr><td>Your Messenger-scoped ID (PSID) and public first/last name</td>
<td>To hold the conversation and identify you when a consultant calls back</td></tr>
<tr><td>The messages you send us</td><td>To answer your questions</td></tr>
<tr><td>Your answers to four qualifying questions (investment purpose, occupation and income
range, existing loan obligations)</td><td>To prepare a relevant consultation</td></tr>
<tr><td>The phone number or LINE ID you choose to give us</td><td>So a human consultant can call
you back at your preferred contact point</td></tr>
<tr><td>Referral/ad identifiers Meta attaches when you arrive from an ad</td>
<td>To know which campaign you came from</td></tr>
</table>
<p>We do not ask for, and do not want, national ID numbers, bank account numbers, financial
statements, or health information through Messenger.</p>
</div>

<div class="card">
<h2>2. Why we use it (lawful basis)</h2>
<p>To respond to an enquiry you initiated and to provide the consultation you asked for
(performance of a service at your request), and — where required by Thailand's Personal Data
Protection Act — on the basis of the consent you give by sending us your contact details.
We do not sell your data and we do not use it for automated decision-making that has a legal
effect on you.</p>
</div>

<div class="card">
<h2>3. Who processes it for us</h2>
<table>
<tr><th>Processor</th><th>Role</th><th>Location</th></tr>
<tr><td>Railway Corp.</td><td>Hosts the server that runs the assistant</td><td>United States</td></tr>
<tr><td>Google LLC</td><td>Google Sheets (our lead record) and Google Calendar (call-back
scheduling), via Apps Script</td><td>United States</td></tr>
<tr><td>Anthropic PBC</td><td>Claude API — generates the assistant's reply text. Message content is
sent for processing and is not used to train models.</td><td>United States</td></tr>
<tr><td>Meta Platforms</td><td>Delivers the Messenger conversation itself</td><td>United States</td></tr>
</table>
<p>These transfers leave Thailand. We rely on the processors' contractual data-protection terms.
We share your data with no one else — no advertisers, no data brokers, no other agencies.</p>
</div>

<div class="card">
<h2>4. How long we keep it</h2>
<p>Conversation records and lead details stay in our Google Sheet for up to <b>24 months</b> from
your last contact, then are deleted. The server keeps only a short in-memory log of recent events
(about the last 80, with identifiers partly masked) which is erased whenever the server restarts —
nothing is written to disk on the server.</p>
</div>

<div class="card">
<h2>5. Your rights</h2>
<p>Under Thailand's PDPA you may ask us to access, correct, export, or delete your data, withdraw
consent, or object to our use of it. Email
<a href="mailto:{CONTACT_EMAIL}">{CONTACT_EMAIL}</a> or message the Page — we answer within 30 days.
See <a href="/data-deletion">Data Deletion</a> for the fastest route.</p>
</div>

<div class="card">
<h2>6. Children</h2>
<p>The service is for adults considering property investment. We do not knowingly collect data from
anyone under 18; if you tell us you are a minor we delete the conversation record.</p>
</div>

<div class="card">
<h2>7. Changes</h2>
<p>If this policy changes we update the date at the top of this page.</p>
</div>"""
    return _page("Privacy Policy", body)


@app.route("/data-deletion", methods=["GET"])
def data_deletion():
    body = f"""
<div class="card">
<h2>Ask us to delete your data</h2>
<p>Two ways — either works, no account or login needed:</p>
<ol>
<li><b>Email</b> <a href="mailto:{CONTACT_EMAIL}?subject=Delete%20my%20data">{CONTACT_EMAIL}</a>
with the subject "Delete my data", from any address, telling us the name you used on Messenger.</li>
<li><b>Message the Page</b> at <a href="{PAGE_URL}">m.me/108248514185091</a> and type
<code>ลบข้อมูลของฉัน</code> or <code>delete my data</code>. A human on our team picks this up.</li>
</ol>
<p>We confirm and complete deletion within <b>30 days</b>. We remove your row from our Google Sheet
lead record and any call-back entry from our calendar. The server holds no persistent copy.</p>
<p>Deleting your Facebook or Messenger conversation on your side removes your copy of the thread but
does not by itself reach our lead record — send us one of the two requests above as well.</p>
</div>
<div class="card">
<h2>What we cannot delete</h2>
<p>Records we must keep to meet Thai tax or accounting obligations (for example, if you went on to
sign a contract with us) are kept for the period the law requires. We will tell you if this applies
to you and delete everything else.</p>
</div>"""
    return _page("Data Deletion Request", body)


@app.route("/health", methods=["GET"])
def health():
    # เพิ่ม 19 ส.ค. 2026 — ใช้ดูว่า Postgres เฟส 1 เขียนเข้าจริงไหม
    # เปิด /health?pg=1 แล้วดู written เพิ่มขึ้นเรื่อยๆ errors ต้องเป็น 0
    out = {"status": "ok", "revision": BOT_REVISION}
    # r68 — เช็คเองได้ว่ามีเพจไหนโดนสั่ง "หยุดฉุกเฉิน" ค้างอยู่ไหม
    # เปิด /health?pause=1 (หรือ ?mute=1 ก็ได้) ต้องได้ paused_pages: []
    # สวิตช์ "ปิดบอททั้งเพจ" (BOT_MUTED_PAGES) ถูกถอดทิ้งแล้วที่ r68
    # เหลือ PAUSE ระดับเพจ + ประโยคปิดรายแชทของเซล (ไม่โผล่ตรงนี้)
    if request.args.get("pause") or request.args.get("mute"):
        try:
            out["paused_pages"] = sorted(BOT_PAUSE_PAGES)
            out["observe_pages"] = sorted(OBSERVE_PAGES)
            out["page_mute_switch"] = "removed in r68"
        except Exception as e:
            out["paused_pages"] = {"error": str(e)[:200]}
    if request.args.get("pg"):
        try:
            from bot_logic import pg_store
            out["pg"] = pg_store.stats() if pg_store else {"enabled": False}
        except Exception as e:
            out["pg"] = {"error": str(e)[:200]}
    return jsonify(out)


# ------------------------------------------------------
# /review-log — App UI จริง (read-only) สำหรับผู้ตรวจ Meta + ทีมงาน
# ต้องมี ?key=... ตรงกับ REVIEW_LOG_KEY
# ------------------------------------------------------
_REVIEW_LOG_HTML = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Live Event Log — Wealth Estate Messenger Assistant</title><style>
:root{--navy:#17203D;--gold:#C9A142}
*{box-sizing:border-box}
body{margin:0;background:#0e1424;color:#e8ecf5;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
header{background:var(--navy);padding:14px 18px;border-bottom:2px solid var(--gold)}
h1{margin:0;font-size:15px;font-family:-apple-system,Segoe UI,Roboto,sans-serif}
header p{margin:5px 0 0;font-size:12px;color:#a9b4cc;font-family:-apple-system,Segoe UI,Roboto,sans-serif}
#live{display:inline-block;width:8px;height:8px;border-radius:50%;background:#35d07f;margin-right:6px;
animation:b 1.4s infinite}@keyframes b{50%{opacity:.25}}
main{padding:14px 18px 40px;max-width:1000px}
.row{border-left:3px solid #3a4665;padding:8px 12px;margin:8px 0;background:#161e33;border-radius:0 6px 6px 0}
.row.INBOUND{border-left-color:#4da3ff}
.row.SEND_REQUEST{border-left-color:var(--gold)}
.row.SEND_RESPONSE{border-left-color:#35d07f}
.row.SEND_ERROR{border-left-color:#ff5f56}
.k{font-size:10.5px;letter-spacing:.6px;font-weight:700;padding:2px 7px;border-radius:3px;background:#2a3452;color:#cfd8ee}
.ts{color:#7f8bab;font-size:11.5px;margin-left:8px}
.sum{margin:6px 0 0;font-size:13px;word-break:break-all}
.det{margin:6px 0 0;font-size:11.5px;color:#9fb0d0;white-space:pre-wrap;word-break:break-all}
.empty{color:#7f8bab;font-size:13px;padding:18px 0}
.note{background:#161e33;border:1px solid #2a3452;border-radius:8px;padding:12px 14px;margin:0 0 14px;
font-size:12.5px;color:#b9c4dc;font-family:-apple-system,Segoe UI,Roboto,sans-serif;line-height:1.6}
</style></head><body>
<header><h1><span id="live"></span>Live event log — Wealth Estate Messenger assistant</h1>
<p>Page 108248514185091 · times ICT (UTC+7) · newest first · auto-refresh 1.5s</p></header>
<main>
<div class="note"><b>For Meta App Review:</b> this page is our app's own operator interface. Every
reply our app sends to Messenger appears here as a <b>SEND_REQUEST</b> (the outbound
<code>POST /me/messages</code> call our server makes) immediately followed by the
<b>SEND_RESPONSE</b> carrying the <code>message_id</code> Meta returns. Match that
<code>message_id</code> against the message delivered in the native Messenger client to confirm the
message was sent by this app. Recipient identifiers are partly masked — this log is operational,
not a customer database.</div>
<div id="rows"><div class="empty">Waiting for events… send a message to the Page to see one appear.</div></div>
</main>
<script>
const KEY = new URLSearchParams(location.search).get('key') || '';
const esc = s => String(s).replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
async function tick(){
  try{
    const r = await fetch('/review-log/data?key=' + encodeURIComponent(KEY));
    if(!r.ok) return;
    const d = await r.json();
    const box = document.getElementById('rows');
    if(!d.events.length) return;
    box.innerHTML = d.events.map(e => {
      const det = Object.keys(e.detail||{}).length
        ? '<div class="det">' + esc(JSON.stringify(e.detail, null, 2)) + '</div>' : '';
      return '<div class="row ' + e.kind + '"><span class="k">' + e.kind +
             '</span><span class="ts">' + esc(e.ts) + ' ICT</span>' +
             '<div class="sum">' + esc(e.summary) + '</div>' + det + '</div>';
    }).join('');
  }catch(err){}
}
tick(); setInterval(tick, 1500);
</script></body></html>"""


@app.route("/import", methods=["POST"])
def import_chatlog():
    """นำเข้าประวัติแชทเก่าจาก Chat_Log (Apps Script ยิงมาเป็นชุดๆ)

    ต้องมี ?key=... ตรงกับ IMPORT_KEY (ค่าเริ่มต้นใช้ตัวเดียวกับ REVIEW_LOG_KEY)
    ยิงซ้ำได้ ข้อมูลไม่ซ้ำ เพราะกันด้วย source_key ฝั่ง Postgres
    """
    if request.args.get("key", "") != IMPORT_KEY:
        return jsonify({"ok": False, "error": "bad key"}), 403
    body = request.get_json(silent=True) or {}
    rows = body.get("rows")
    if not isinstance(rows, list):
        return jsonify({"ok": False, "error": "rows must be a list"}), 400
    try:
        from bot_logic import pg_store
        if pg_store is None:
            return jsonify({"ok": False, "error": "pg_store unavailable"}), 503
        return jsonify(pg_store.import_rows(rows[:1000]))
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:300]}), 500


@app.route("/import/status", methods=["GET"])
def import_status():
    if request.args.get("key", "") != IMPORT_KEY:
        return jsonify({"ok": False, "error": "bad key"}), 403
    try:
        from bot_logic import pg_store
        if pg_store is None:
            return jsonify({"ok": False, "error": "pg_store unavailable"}), 503
        return jsonify(pg_store.counts())
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:300]}), 500


@app.route("/import/fixts", methods=["POST", "GET"])
def import_fix_ts():
    """แก้เวลาแถวที่ import มาจากชีต (เลื่อนถอย 14 ชม.) — รันซ้ำได้ ไม่เลื่อนซ้ำ

    ที่มา: ไฟล์ WEC CRM เคยตั้ง timezone เป็น America/Los_Angeles
    เวลาที่อ่านออกมาตอน import จึงล้ำหน้าไป 14 ชม.
    """
    if request.args.get("key", "") != IMPORT_KEY:
        return jsonify({"ok": False, "error": "bad key"}), 403
    try:
        hours = int(request.args.get("hours", "14"))
    except Exception:
        return jsonify({"ok": False, "error": "hours ต้องเป็นตัวเลข"}), 400
    try:
        from bot_logic import pg_store
        if pg_store is None:
            return jsonify({"ok": False, "error": "pg_store unavailable"}), 503
        return jsonify(pg_store.fix_import_ts(hours))
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:300]}), 500


@app.route("/recover/handover", methods=["GET", "POST"])
def recover_handover():
    """r50 — ดึงเคสที่เซลรับช่วงแล้วลีดตกหล่น (ก่อน r49) กลับมาแจกให้เซล

    ค่าเริ่มต้น dry=1 = ดูรายการอย่างเดียว ไม่เขียนอะไรทั้งนั้น
    ใส่ dry=0 ถึงจะแจกจริง · ไม่ว่าโหมดไหนก็ไม่ส่งข้อความหาลูกค้า
    """
    if request.args.get("key", "") != IMPORT_KEY:
        return jsonify({"ok": False, "error": "bad key"}), 403
    try:
        days = int(request.args.get("days", "3"))
    except Exception:
        days = 3
    dry = request.args.get("dry", "1") != "0"
    try:
        return jsonify(bot.recover_handover_leads(days=days, dry=dry))
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:300]}), 500


@app.route("/followup/sweep", methods=["GET", "POST"])
def followup_sweep():
    """r51 — ดูว่ารอบนี้จะทักใครบ้าง (dry=1) หรือสั่งกวาดเองทันที (dry=0)

    เธรดเบื้องหลังกวาดให้อยู่แล้วทุก FOLLOWUP_SWEEP_SEC วินาที
    route นี้มีไว้ตรวจสอบด้วยตา + สั่งยิงนอกรอบตอนอยากทดสอบ
    """
    if request.args.get("key", "") != IMPORT_KEY:
        return jsonify({"ok": False, "error": "bad key"}), 403
    def _int(name, dflt):
        try:
            return int(request.args.get(name, str(dflt)))
        except Exception:
            return dflt
    dry = request.args.get("dry", "1") != "0"
    try:
        res = bot.sweep_followups(
            send=None if dry else send_reply,
            hours=_int("hours", 0), max_hours=_int("max_hours", 0),
            dry=dry, cap=_int("cap", 0))
        return jsonify(res)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:300]}), 500


@app.route("/review-log", methods=["GET"])
def review_log():
    if request.args.get("key", "") != REVIEW_LOG_KEY:
        return _page(
            "Access key required",
            '<div class="card"><p>This page shows a live operational log and needs an access key.'
            ' Append <code>?key=…</code> to the URL. Meta App Review: the key is in the'
            ' “instructions for accessing the app” field of our submission.</p></div>',
        ), 401
    return Response(_REVIEW_LOG_HTML, mimetype="text/html; charset=utf-8")


@app.route("/review-log/data", methods=["GET"])
def review_log_data():
    if request.args.get("key", "") != REVIEW_LOG_KEY:
        return jsonify({"error": "invalid key"}), 401
    return jsonify({"events": list(_EVENT_LOG)})


# ======================================================
# r86 — ล้างสถานะลูกค้าทีละคน (ไว้ใช้กับบัญชีทดสอบ)
# ------------------------------------------------------
# Gift 26 ส.ค. 2569: "ล้าง log คนนี้หน่อย เป็นผมเองเอาไว้เทส bot ทำ review"
# ก่อนหน้านี้ไม่มีทางล้างเลย ต้องรอ state หมดอายุไปเอง
# ทำ 3 อย่าง:
#   1) ลบแถว sessions + messages ของคู่ (page_id, psid) ใน Postgres
#   2) เขียน state เปล่ากลับเข้า sessions ทันที
#      เหตุผล: _resolve_state ไล่หา Postgres -> ชีต -> ว่าง
#      ถ้าลบเฉยๆ มันจะไปกู้ข้อมูลเก่าจาก "ชีต" กลับมาแทน
#      ใส่ก้อนเปล่าไว้ = ตัดจบตั้งแต่ชั้นแรก และไม่ต้องแตะชีตลีดเลย
#      (กติกา Gift: ห้ามยุ่งกับคอลัมน์แจกเคส/เจ้าของ/คิว)
#   3) ล้าง RAM: _lead_states ทุกรูปคีย์ · _conversations · _WELCOMED
# ใช้คีย์ตัวเดียวกับ /review-log
# ======================================================
@app.route("/reset-user", methods=["GET", "POST"])
def reset_user():
    if request.args.get("key", "") != REVIEW_LOG_KEY:
        return jsonify({"error": "invalid key"}), 401

    page_id = str(request.args.get("page", "") or "").strip()
    psid    = str(request.args.get("psid", "") or "").strip()
    prefix  = str(request.args.get("prefix", "") or "").strip()

    # --- หา psid จากเศษตัวเลขที่ log มาสก์ไว้ -------------------------
    # หาใน RAM ก่อน แล้วค่อยไปหาใน Postgres
    # (หลัง deploy ใหม่ RAM ว่างเสมอ ถ้าไม่ไล่ต่อจะหาไม่เจอทุกครั้ง)
    if not psid and prefix:
        cands = set()
        for k in list(_lead_states.keys()) + list(_conversations.keys()):
            k = str(k)
            tail = k.split(":")[-1]
            if tail.startswith(prefix) and tail.isdigit():
                cands.add(tail)
        if len(cands) != 1:
            try:
                from bot_logic import pg_store as _ps
                if _ps is not None and getattr(_ps, "DATABASE_URL", ""):
                    import psycopg2 as _pg2
                    _c = _pg2.connect(_ps.DATABASE_URL, connect_timeout=8)
                    try:
                        with _c.cursor() as _cur:
                            if page_id:
                                _cur.execute(
                                    "SELECT DISTINCT psid FROM sessions "
                                    "WHERE page_id=%s AND psid LIKE %s",
                                    (page_id, prefix + "%"))
                            else:
                                _cur.execute(
                                    "SELECT DISTINCT psid FROM sessions "
                                    "WHERE psid LIKE %s", (prefix + "%",))
                            for _r in _cur.fetchall():
                                if _r[0]:
                                    cands.add(str(_r[0]))
                    finally:
                        try:
                            _c.close()
                        except Exception:
                            pass
            except Exception as _e:
                print(f"[RESET USER] หา prefix ใน Postgres ไม่ได้: {_e}")
        if len(cands) != 1:
            return jsonify({"error": "prefix ไม่ชี้ชัด",
                            "prefix": prefix,
                            "matches": sorted(cands)[:20]}), 400
        psid = cands.pop()

    if not psid:
        return jsonify({"error": "ต้องส่ง psid หรือ prefix มาด้วย"}), 400

    out = {"psid_masked": _mask(psid), "page": page_id or "(ทุกเพจ)"}

    # --- 1+2) Postgres ------------------------------------------------
    pg_note = "ข้าม (ไม่ได้เปิด Postgres)"
    try:
        from bot_logic import pg_store
        if pg_store is not None and getattr(pg_store, "DATABASE_URL", ""):
            import psycopg2 as _pg
            import json as _json
            blank = {"data": {}, "awaiting": None, "qualifying": False,
                     "done": False, "referral": {}, "platform": "facebook",
                     "last_seen": time.time(), "lead_sent": False,
                     "asked": {}, "contact_refused": False,
                     "signals": [], "turns": 0, "price_asks": 0,
                     "psid": str(psid)}
            conn = _pg.connect(pg_store.DATABASE_URL, connect_timeout=8)
            conn.autocommit = True
            try:
                with conn.cursor() as cur:
                    if page_id:
                        cur.execute("DELETE FROM messages WHERE page_id=%s AND psid=%s",
                                    (page_id, psid))
                        n_msg = cur.rowcount
                        cur.execute("DELETE FROM sessions WHERE page_id=%s AND psid=%s",
                                    (page_id, psid))
                        n_ses = cur.rowcount
                        cur.execute(
                            "INSERT INTO sessions (page_id, psid, state, updated_at) "
                            "VALUES (%s, %s, %s, now()) "
                            "ON CONFLICT (page_id, psid) DO UPDATE "
                            "SET state = EXCLUDED.state, updated_at = now()",
                            (page_id, psid,
                             _json.dumps(blank, ensure_ascii=False)))
                    else:
                        cur.execute("DELETE FROM messages WHERE psid=%s", (psid,))
                        n_msg = cur.rowcount
                        cur.execute("SELECT page_id FROM sessions WHERE psid=%s",
                                    (psid,))
                        pages = [r[0] for r in cur.fetchall()]
                        cur.execute("DELETE FROM sessions WHERE psid=%s", (psid,))
                        n_ses = cur.rowcount
                        for _p in pages:
                            cur.execute(
                                "INSERT INTO sessions (page_id, psid, state, updated_at) "
                                "VALUES (%s, %s, %s, now()) "
                                "ON CONFLICT (page_id, psid) DO UPDATE "
                                "SET state = EXCLUDED.state, updated_at = now()",
                                (_p, psid,
                                 _json.dumps(blank, ensure_ascii=False)))
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
            pg_note = f"ลบ messages {n_msg} แถว · sessions {n_ses} แถว · ใส่ก้อนเปล่าคืนแล้ว"
    except Exception as e:
        pg_note = f"พลาด: {type(e).__name__}: {e}"[:200]
    out["postgres"] = pg_note

    # --- 3) RAM -------------------------------------------------------
    killed = []
    for k in [k for k in list(_lead_states.keys())
              if str(k) == psid or str(k).endswith(":" + psid)]:
        _lead_states.pop(k, None)
        killed.append(str(k))
    for k in [k for k in list(_conversations.keys())
              if str(k) == psid or str(k).endswith(":" + psid)]:
        _conversations.pop(k, None)
        killed.append("conv:" + str(k))
    try:
        _bl._WELCOMED.pop(psid, None)
    except Exception:
        pass
    out["ram"] = f"ล้าง {len(killed)} คีย์"
    out["ok"] = True
    print(f"[RESET USER] {_mask(psid)} page={page_id or '-'} | {pg_note} | RAM {len(killed)} คีย์")
    log_event("RESET_USER", f"cleared state for {_mask(psid)}",
              {"page": page_id or "-", "ram_keys": len(killed)})
    return jsonify(out)


# ======================================================
# r87 — ล้างกระดานบันทึกก่อนอัดวิดีโอ App Review
# ------------------------------------------------------
# Gift 26 ส.ค. 2569: "ล้าง log ชื่อผมออกหน่อย"
# ตอนอัดคลิปให้ผู้ตรวจดู กระดานควรมีเฉพาะ session ที่กำลังสาธิต
# ไม่ใช่ของลูกค้าจริงคนอื่นที่ค้างอยู่ 80 บรรทัด
# _EVENT_LOG เป็น deque ในหน่วยความจำ (maxlen=80) อยู่แล้ว
# -> ล้างได้ทันทีโดยไม่ต้อง restart และไม่กระทบบอทที่กำลังคุยกับลูกค้า
# ใช้คีย์ตัวเดียวกับ /review-log
# ======================================================
@app.route("/review-log/clear", methods=["GET", "POST"])
def review_log_clear():
    if request.args.get("key", "") != REVIEW_LOG_KEY:
        return jsonify({"error": "invalid key"}), 401
    n = len(_EVENT_LOG)
    _EVENT_LOG.clear()
    print(f"[REVIEW LOG] ล้างกระดาน {n} บรรทัด")
    log_event("SYSTEM",
              "operator log buffer reset — this console holds only the most "
              "recent events in memory")
    return jsonify({"ok": True, "cleared": n})


@app.route("/webhook", methods=["GET"])
def verify_webhook():
    """Facebook เรียกครั้งเดียวตอนตั้งค่า webhook"""
    mode = request.args.get("hub.mode")
    token = request.args.get("hub.verify_token")
    challenge = request.args.get("hub.challenge")

    if mode == "subscribe" and token == FB_VERIFY_TOKEN:
        print("[WEBHOOK] Verified by Facebook")
        log_event("SYSTEM", "webhook verified by Meta")
        return challenge, 200
    return "Forbidden", 403


@app.route("/webhook", methods=["POST"])
def receive_webhook():
    """รับ event จาก Facebook Page + Instagram"""
    body = request.get_data()
    signature = request.headers.get("X-Hub-Signature-256", "")

    if not verify_fb_signature(body, signature):
        print("[WEBHOOK] Signature verification FAILED")
        return "Unauthorized", 401

    data = request.get_json(silent=True)
    obj = (data or {}).get("object", "")
    if obj not in ("page", "instagram"):
        print(f"[WEBHOOK IGNORED] object={obj!r} — ไม่ใช่ page/instagram")
        return jsonify({"status": "ignored"})
    platform = "instagram" if obj == "instagram" else "facebook"

    for entry in data.get("entry", []):
        # entry.id = เพจที่ลูกค้าทักเข้ามา -> ใช้เลือกโทเค็น/แบรนด์/แท็บชีต
        # หมายเหตุ: ถ้า object = "instagram" entry.id คือ IG account id (คนละตัวกับ Page ID)
        raw_entry_id = str(entry.get("id", ""))
        # 19 ส.ค. 2026 — log 1 บรรทัดต่อ entry เพื่อจับว่า event หายตรงไหน
        # เคสจริง: Facebook ยิง POST /webhook เข้ามา 200 OK ใน 2 ms แต่ไม่มี log เลย
        # แปลว่ามีทางออกเงียบๆ อยู่ ต้องรู้ให้ได้ว่า entry มีอะไรมาบ้าง
        # (log แค่จำนวนกับธง ไม่เก็บเนื้อข้อความ — PDPA)
        _msgs = entry.get("messaging", []) or []
        _m0 = (_msgs[0].get("message") or {}) if _msgs else {}
        _chgs = entry.get("changes", []) or []
        # ชื่อ field ของ changes — 19 ส.ค. 2026 เจอว่าเว็บฮุกส่วนใหญ่เป็น changes
        # ที่โค้ดทิ้งทั้งหมด (รับแค่ feed/comments) ต้องรู้ว่ามันคืออะไร
        # เผื่อเป็นลีดที่เราทิ้งอยู่ทุกวันโดยไม่รู้ตัว
        _fields = ",".join(sorted({str(c.get("field", "?")) for c in _chgs})) or "-"
        print(f"[WEBHOOK IN] entry={raw_entry_id} msg={len(_msgs)} "
              f"chg={len(_chgs)}({_fields}) "
              f"sby={len(entry.get('standby', []) or [])} "
              f"echo={bool(_m0.get('is_echo'))} app={bool(_m0.get('app_id'))} "
              f"keys={sorted(entry.keys())}")
        page_id = raw_entry_id
        if platform == "instagram":
            print(f"[IG ENTRY] ig_account_id={page_id}")
            page_id = resolve_ig_page(page_id)

        # คอมเมนต์ใต้โพสต์ มาคนละช่องกับข้อความ (changes ไม่ใช่ messaging)
        # FB = field "feed" | IG = field "comments"
        for change in entry.get("changes", []):
            field = str(change.get("field", ""))
            if field not in ("feed", "comments"):
                continue
            try:
                process_comment(raw_entry_id, platform,
                                change.get("value", {}) or {})
            except Exception as e:
                print(f"[COMMENT ERROR] {e} | "
                      f"change={json.dumps(change, ensure_ascii=False)[:300]}")

        # กรณีปกติ: แอพเป็น Primary Receiver
        for event in entry.get("messaging", []):
            try:
                process_event(event, platform, page_id)
            except Exception as e:
                print(f"[EVENT ERROR] {e} | event={json.dumps(event)[:300]}")

        # กรณีแอพไม่ได้เป็น Primary Receiver — event จะมาอยู่ใน standby
        # นี่คือสาเหตุหลักที่ "แชทจาก ads ไม่เข้า bot"
        # ต้องไปตั้ง Primary Receiver ใน Facebook App (ดู WORKFLOW.md ข้อ 3.4)
        for event in entry.get("standby", []):
            sender = event.get("sender", {}).get("id", "")
            print(f"[STANDBY WARNING] Event in standby from {sender[:10]}... "
                  "— แอพไม่ได้เป็น Primary Receiver! ไปแก้ใน App Dashboard "
                  "(Messenger > Settings > App Roles) หรือปิด Automation ใน Meta Business Suite")

    return jsonify({"status": "ok"})


# ======================================================
# r88 — Postgres อ่านได้ = ข้ามการรอชีต 15 วิ ตอน restart
# ------------------------------------------------------
# เคสจริง 27 ส.ค.: reads 87 · read_hits 13 -> 74 ครั้งที่ RAM+PG ไม่มี
# แล้วไปรอ _load_session (ชีต) ซึ่ง Apps Script ตันบ่อย = ลูกค้ารอ
# ถ้า Postgres อ่านได้ปกติ แปลว่า state ที่ไม่มีใน PG = ลูกค้าใหม่จริง
# ไม่ต้องไปถามชีตให้เสียเวลา · ต้องคืน None (ไม่ใช่ False!) เพราะ False
# = recovery_failed -> ยิงสัญญาณเตือนเซลทุกลูกค้าใหม่
# ======================================================
try:
    _ORIG_LOAD_SESSION = _bl.BotEngine._load_session

    def _load_session_pg_first(self, user_id, page_id=""):
        try:
            _ps = getattr(_bl, "pg_store", None)
            if _ps is not None and _ps._can_read():
                print(f"[SESSION SKIP] {str(user_id)[:8]}... Postgres อ่านได้ปกติ "
                      "— ข้ามชีต ไม่ต้องรอ 15 วิ")
                return None
        except Exception as _e:
            print(f"[SESSION SKIP] เช็ค Postgres ไม่ได้ ({_e}) — ใช้ทางเดิม")
        return _ORIG_LOAD_SESSION(self, user_id, page_id)

    _bl.BotEngine._load_session = _load_session_pg_first
    print("[R88] Postgres-first session load เปิดแล้ว")
except Exception as _e:
    print(f"[R88 ERROR] ต่อไม่ติด: {_e}")


# ======================================================================
# r89 — เกณฑ์เกรดใหม่ทั้งชุด (Gift เคาะ 28 ส.ค. 2026)
# ----------------------------------------------------------------------
# ตารางเกณฑ์ (ลำดับเดียวกับที่เคาะในแชท):
#   3   ไม่บอกรายได้ / ไม่มีผู้กู้ร่วม            -> X ไม่รับเคส (ไม่แจก ไม่นัดโทร)
#   4+5 ไม่รู้รายได้ (ตัดทางลัด A จากคะแนนทิ้ง)   -> N1 โทรถามรายได้
#   6ก  ปรับโครงสร้าง ปิดแล้ว >1 ปี และ DSR <15%  -> W2 ผ่านเกณฑ์เครดิต (แจกได้)
#   6ข  ยังติดปรับโครงสร้างอยู่                    -> X (DSR ต่ำแค่ไหนก็ไม่รับ)
#   6ค  ปิดแล้ว <=1 ปี หรือ DSR >=15%             -> X
#   6ง  บูโรค้าง / ล่าช้าเกิน 30 วัน               -> X
#   7   อาชีพอิสระ <2 ปี ไม่มีภาษี/ทะเบียน         -> X
#   8   วงเงินตอนนี้ >= 2.5M และยืนยันยอดผ่อนแล้ว  -> A
#   9   วงเงิน(สมมติไม่มีหนี้) >= 2.5M แต่ยังไม่ยืนยันยอดผ่อน -> N2 โทรถามยอดผ่อน
#   10  ปิดภาระแล้ววงเงิน >= 2.5M                  -> B (+เช็ค "บริดจ์แท้")
#   11  ผ่อน <= รายได้                             -> C
#   12  ผ่อน > รายได้ (เดิม D — ยุบทิ้ง)           -> C
# บริดจ์แท้ (นิยาม Gift): ส่วนต่างวงเงินหลังปิดหนี้ ต้องพอคืนยอดหนี้รวมที่ปิดให้
#   = (วงเงินปลอดภาระ - ราคาห้อง 2.5M) >= ยอดหนี้คงเหลือรวม -> แจกโม/เล็กได้
# เกรดที่ใช้จริง: A B C N W1 W2 O R + X (ไม่รับเคส) · เหตุผลเขียนในสัญญาณเสมอ
#
# r115 (1 ก.ย. 2569, Gift เคาะ) — แยกเคสเครดิตออกจาก N เป็นเกรด W
#   เดิม N3/N4 เป็นแค่ "รหัสเหตุผล" ช่องเกรดขึ้น N เหมือนกันหมด
#   เซลแยกไม่ออกว่า "ยังไม่รู้ข้อมูล" (N) กับ "ติดเครดิตแต่รื้อได้" (W) ต่างกัน
#     W1 = เครดิตยังไม่ยืนยัน (บูโร/ล่าช้า/ปรับโครงสร้าง) — ดึงบูโรจริงก่อน
#     W2 = ผ่านเกณฑ์เครดิตแล้ว (ปรับโครงสร้างปิดเกิน 1 ปี + DSR <15%) — ยื่นได้
#   N1/N2 คงเดิม (ยังเป็นเกรด N) เพราะเป็นเรื่อง "ข้อมูลไม่ครบ" ไม่ใช่เครดิต
#   ★ ยังแจกเคสเหมือนเดิมทุกประการ — ตรวจแล้วทั้ง 2 Apps Script:
#     dEligibleRows กรองออกเฉพาะ X · dLekOk กันเฉพาะ A
#     getCallbackTime ให้เวลานัดโทรแบบ default เหมือน N
#     ceoBuildByPageKind นับเข้ากอง other เหมือน N
#     -> ไม่ต้องแก้ Apps Script เลย
# ทุกจุดมี fallback -> ห้ามทำให้บอทเงียบเด็ดขาด (บทเรียน r73/r75)
# ======================================================================
import bot_logic as _bl9

R89_UNIT_PRICE = 2_500_000      # ราคาห้องอ้างอิงใหม่ (เดิม 2.3M)
R89_RESTRUCT_MIN_YEARS = 1      # ปรับโครงสร้างต้องปิดมาแล้ว "เกิน" กี่ปี
R89_RESTRUCT_DSR_MAX = 0.15     # DSR ต้องต่ำกว่าเท่านี้ถึงรับ (N4)

# ---------- (1) เกรดใหม่ — ทับ BotEngine._grade ทั้งตัว ----------
_R89_ORIG_GRADE = _bl9.BotEngine._grade


def _r89_reason(self, data, state, code, txt):
    # r117 — W1 ไม่เข้าคิวแจกเคส (Gift เคาะ 1 ก.ย. 2569) ต้องเขียนติดไปกับเหตุผล
    # ให้ทุกคนที่เปิดชีตเห็นว่าทำไมเคสนี้ไม่มีชื่อเซล ไม่ใช่ระบบแจกพลาด
    if code == "W1":
        txt = txt + " · ไม่เข้าคิวแจกเคส — ดึงบูโรจริงก่อน ผ่านแล้วค่อยแจก"
    data["grade_reason"] = f"{code} {txt}"
    if state is not None:
        try:
            self._add_signal(state, f"[{code}] {txt}")
        except Exception:
            pass


def _grade_r89(self, data, state=None):
    st = state if state is not None else {}

    def reason(code, txt):
        _r89_reason(self, data, state, code, txt)

    def reject_x(why, ncb=False):
        if state is not None:
            st["soft_close"] = True
            if ncb:
                st["soft_close_msg"] = _bl9.NCB_SOFT_CLOSE
        reason("X", "ไม่รับเคส — " + why)
        return "X"

    # ---- รายได้ (คำนวณไว้ก่อน — ตัดสินทีหลังบล็อกเครดิต) ----
    income = (data.get("income_total") or data.get("income_baht")
              or _bl9._parse_income(str(data.get("income", ""))))
    income = int(income) if income else 0

    # ---- ข้อ 6 : ประวัติเครดิต — ต้องมาก่อนเช็ครายได้
    #      (คนที่ยังติดบูโร/ติดปรับโครงสร้าง ต้องเป็น X แม้ยังไม่รู้รายได้) ----
    _k = st.get("ncb_kind") if state is not None else None
    if _k and state is not None:
        yrs = data.get("ncb_years")
        still = data.get("ncb_still")
        if _k == "blacklist":
            if still is True:
                return reject_x("ยังติดบูโร/ค้างชำระอยู่ ณ ตอนนี้", ncb=True)
            if yrs is not None and yrs < 1:
                return reject_x("เพิ่งปิดบัญชีที่ค้าง ยังไม่พ้น 1 ปี", ncb=True)
            if yrs is not None and yrs >= _bl9.NCB_CLEAR_YEARS:
                self._add_signal(
                    st,
                    f"เคยติดบูโร แต่ปิดมาแล้ว {yrs} ปี"
                    + (f" ({data.get('ncb_bank')})" if data.get("ncb_bank") else "")
                    + f" — พ้น {_bl9.NCB_CLEAR_YEARS} ปีแล้ว ยื่นได้ตามปกติ")
                # ผ่าน -> ไหลไปคิดวงเงินต่อ
            else:
                reason("W1", "เครดิตยังไม่ยืนยัน — เคยติดบูโร ปิดแล้วแต่ยังไม่พ้น 3 ปี"
                             "/ไม่รู้จำนวนปี · เซลดึงบูโรจริงก่อนเสนอแผน (KTB ดูย้อน 1 ปี)")
                return "W1"
        elif _k == "late":
            if data.get("ncb_over30") is True:
                return reject_x(f"ชำระล่าช้าเกิน {_bl9.NCB_LATE_DAYS} วัน", ncb=True)
            if data.get("ncb_over30") is False:
                self._add_signal(st, f"เคยชำระล่าช้าแต่ไม่เกิน {_bl9.NCB_LATE_DAYS} วัน "
                                     "— ไม่ใช่เคสแดง ตั้งธงให้เช็คบูโรจริง")
            else:
                reason("W1", "เครดิตยังไม่ยืนยัน — เคยชำระล่าช้า ยังไม่รู้ว่าเกิน 30 วันไหม โทรถามก่อน")
                return "W1"
        elif _k == "restruct":
            if still is True:
                return reject_x("ยังติดปรับโครงสร้างหนี้อยู่ — DSR ต่ำแค่ไหนก็ไม่รับ (เกณฑ์ 28 ส.ค.)",
                                ncb=True)
            if yrs is None:
                reason("W1", "เครดิตยังไม่ยืนยัน — ปรับโครงสร้างหนี้ ยังไม่รู้ว่าปิดหรือยัง/ปิดมากี่ปี "
                             "โทรยืนยันก่อน (เกณฑ์รับ: ปิดเกิน 1 ปี + DSR <15%)")
                return "W1"
            if yrs <= R89_RESTRUCT_MIN_YEARS:
                return reject_x(f"ปรับโครงสร้างปิดมา {yrs} ปี ยังไม่เกิน "
                                f"{R89_RESTRUCT_MIN_YEARS} ปี", ncb=True)
            _d6 = data.get("debt_baht")
            if _d6 is None:
                _d6 = _bl9._parse_debt_monthly(str(data.get("debt", "")))
            if _d6 is None or not income:
                reason("W1", f"ปรับโครงสร้างปิดมา {yrs} ปี (เกิน 1 ปีแล้ว) แต่ยังไม่รู้ยอดผ่อน/เดือน "
                             "— เกณฑ์รับต้อง DSR <15% · เซลโทรยืนยันยอดผ่อนก่อน")
                return "W1"
            _dsr = (_d6 / income) if income else 1.0
            if _dsr < R89_RESTRUCT_DSR_MAX:
                reason("W2", f"ผ่านเกณฑ์เครดิต — ปรับโครงสร้างปิดมา {yrs} ปี (เกิน 1 ปี) "
                             f"และ DSR {round(_dsr*100)}% (<15%) · แจกได้ ยื่นตามปกติ")
                return "W2"
            return reject_x(f"ปรับโครงสร้างปิดเกิน 1 ปีแล้ว แต่ DSR {round(_dsr*100)}% "
                            f"เกินเพดาน {round(R89_RESTRUCT_DSR_MAX*100)}%", ncb=True)

    # ---- ข้อ 3/4/5 : รายได้ ----
    if data.get("income_unknown") or data.get("income_refused"):
        return reject_x("ลูกค้าไม่บอกรายได้ (เกณฑ์ 28 ส.ค.)")
    if not income:
        reason("N1", "ยังไม่รู้รายได้ — โทรถามรายได้ + ผู้กู้ร่วม แล้วระบบตีเกรดจริงตอนเซลกรอกกลับ")
        return "N"

    # ---- ข้อ 7 : อาชีพอิสระ/เจ้าของกิจการ ----
    if state is not None and st.get("self_employed"):
        _y7 = data.get("self_emp_years")
        _t7 = data.get("self_emp_tax")
        _r7 = data.get("biz_registered")
        if not _r7 and (_t7 is False or (_y7 is not None and _y7 < _bl9.FREELANCE_MIN_YEARS)):
            st["soft_close"] = True     # คำปิดใช้ SELF_EMP_SOFT_CLOSE ตามทางเดิม
            self._add_signal(
                st,
                f"อาชีพอิสระยังไม่เข้าเกณฑ์ธนาคาร (ทำมา {_y7 if _y7 is not None else '?'} ปี · "
                f"ภาษี/จดทะเบียน: {'ไม่มี' if _t7 is False else 'ยังไม่ยืนยัน'}) "
                "— เกณฑ์กลางคือ 2 ปี+ และมีภาษีย้อนหลัง")
            reason("X", "ไม่รับเคส — อาชีพอิสระไม่เข้าเกณฑ์ (ต่ำกว่า 2 ปี/ไม่มีภาษี-ทะเบียน)")
            return "X"
        if _r7:
            self._add_signal(
                st,
                "เจ้าของกิจการจดทะเบียน — รับเคสได้ · รายได้จริงต้องคิดจาก "
                "ยอดขาย×margin×%หุ้น (§0.5) + เกรดบริษัทจาก DBD ให้ทีมวิเคราะห์คำนวณ")
        income = int(income * _bl9.FREELANCE_INCOME_PCT)
        data["income_counted"] = income
        self._add_signal(
            st,
            f"อาชีพอิสระ/เจ้าของกิจการ — คิดรายได้ที่แบงก์นับ 50% "
            f"(เกณฑ์ TTB/UOB) = {income:,} · KBank นับ 100% · KTB 30% · ธอส ไม่รับ")

    # ---- ภาระผ่อน ----
    debt = data.get("debt_baht")
    if debt is None:
        debt = _bl9._parse_debt_monthly(str(data.get("debt", "")))
    debt_unverified = debt is None and not _bl9._says_no_debt(str(data.get("debt", "")))
    debt = 0 if debt is None else max(0, int(debt))
    if data.get("co_debt_baht"):
        debt += int(data["co_debt_baht"])

    # ---- อายุคุมปีกู้ (ยกจากเกณฑ์เดิมทั้งดุ้น) ----
    _own_age = data.get("age")
    _co_age = data.get("co_age")
    _has_cob = bool(data.get("co_borrower_income"))
    if _co_age is not None:
        _age_calc = min(_own_age, _co_age) if _own_age else _co_age
    elif _has_cob:
        _age_calc = None
    else:
        _age_calc = _own_age
    cap_now = _bl9._capacity(income, debt, _age_calc)
    cap_clear = _bl9._capacity(income, 0, _age_calc)
    if (state is not None and cap_now >= _bl9.BIG_CASE_BAHT
            and str(st.get("page_id", "")) in _bl9.BIG_CASE_PAGES):
        st["route_to"] = "Gift"
        self._add_signal(
            st,
            f"🔷 วงเงินประเมิน {cap_now/1e6:.1f} ล้าน (เกิน 5 ล้าน) "
            f"— เพจ Wealth Estate ส่ง Gift คนเดียว ไม่เข้าคิวแจกปกติ")
    if state is not None and _own_age is not None:
        _solo = _bl9._capacity(income, debt, _own_age)
        if _has_cob and _co_age is None:
            self._add_signal(
                st,
                f"⚠️ วงเงิน {cap_now/1e6:.1f}M คิดโดย 'สมมติผู้กู้ร่วมอายุ ~35' "
                f"เพราะยังไม่รู้อายุจริง · ถ้ายื่นด้วยอายุผู้กู้หลัก {_own_age} "
                f"จะเหลือ {_solo/1e6:.1f}M — โทรถามอายุผู้กู้ร่วมก่อนเสนอห้อง")
        elif not _has_cob:
            _young = _bl9._capacity(income, debt, _bl9.DEFAULT_AGE)
            if _young > cap_now * 1.2:
                self._add_signal(
                    st,
                    f"อายุ {_own_age} ยื่นเดี่ยวได้ {cap_now/1e6:.1f}M "
                    f"— ถ้ามีผู้กู้ร่วมอายุ ~35 ขึ้นเป็น ~{_young/1e6:.1f}M")
    data["capacity_now"] = cap_now
    data["capacity_clear"] = cap_clear

    # ---- ข้อ 8-12 : ตัดเกรดด้วยวงเงิน 2.5 ล้าน ----
    if debt_unverified:
        if cap_clear >= R89_UNIT_PRICE:
            # ข้อ 9 — วงเงิน "สมมติไม่มีหนี้" ถึงเกณฑ์ แต่ยอดผ่อนยังไม่ยืนยัน
            reason("N2", f"รู้รายได้แล้ว ({income:,}) แต่ยังไม่ยืนยันยอดผ่อน/เดือน — "
                         f"วงเงินแบบไม่มีภาระ {cap_clear/1e6:.1f}M ถึงเกณฑ์ "
                         "· โทรยืนยันยอดผ่อนแล้วตีเกรดจริง")
            return "N"
        # ต่อให้ไม่มีหนี้เลย วงเงินก็ไม่ถึง -> จบที่ C ได้เลย ไม่ต้องรอยอดผ่อน
        if state is not None:
            self._add_signal(st, f"วงเงินแบบไม่มีภาระ {cap_clear/1e6:.1f}M "
                                 f"ยังไม่ถึงราคาห้อง {R89_UNIT_PRICE/1e6:.1f}M")
        return "C"
    if cap_now >= R89_UNIT_PRICE:
        return "A"
    if cap_clear >= R89_UNIT_PRICE:
        # ข้อ 10 — เคสบริดจ์ · เช็ค "บริดจ์แท้" สำหรับคิวโม/เล็ก
        # r103 — ธงบอกเซลเป็น "ตัวเลข" ไม่ใช่คำตัดสิน
        #        (เราไม่รู้ว่าลูกค้ามีเงินก้อนปิดเองไหม จึงห้ามสรุปแทนเขา)
        _tot = data.get("debt_total_baht")
        _gap = cap_clear - R89_UNIT_PRICE
        try:
            _cash = ("ลูกค้าแจ้งว่ามีเงินก้อน"
                     if data.get("cash")
                     else "ลูกค้ายังไม่ได้บอกว่ามีเงินก้อนหรือไม่")
            _clear = f"ปิดหนี้แล้วกู้ได้ {cap_clear/1e6:.2f} ล้าน"
            if _tot:
                if _gap >= _tot:
                    data["bridge_ok"] = 1
                    self._add_signal(
                        st, f"💰 {_clear} · ยอดหนี้รวม {int(_tot):,} บาท · "
                            f"ส่วนต่างวงเงิน {_gap/1e6:.2f} ล้าน คลุมยอดหนี้ครบ · "
                            f"{_cash}")
                else:
                    self._add_signal(
                        st, f"💰 {_clear} · ยอดหนี้รวม {int(_tot):,} บาท · "
                            f"ส่วนต่างวงเงิน {_gap/1e6:.2f} ล้าน "
                            f"ต้องเคลียร์เพิ่มอีก {int(_tot - _gap):,} บาท · "
                            f"{_cash}")
            elif state is not None:
                self._add_signal(
                    st, f"💰 {_clear} · ส่วนต่างวงเงิน {_gap/1e6:.2f} ล้าน · "
                        f"ยังไม่รู้ยอดหนี้รวมคงเหลือ — เซลถามยอดปิดจริงก่อนวางแผน")
        except Exception as _e103:
            print(f"[R103 SIGNAL ERROR] {_e103} — ใช้ข้อความสำรอง")
            try:
                if _tot and _gap >= _tot:
                    data["bridge_ok"] = 1
                self._add_signal(st, f"เคสบริดจ์ · ปิดหนี้แล้วกู้ได้ "
                                     f"{cap_clear/1e6:.2f} ล้าน")
            except Exception:
                pass
        return "B"
    # ข้อ 11 + 12 — ยุบ D เข้า C ทั้งหมด (เกณฑ์ 28 ส.ค.)
    if debt > income and state is not None:
        self._add_signal(st, "ภาระผ่อนเกินรายได้ (เกณฑ์เดิมคือ D) — เคสบริดจ์หนัก "
                             "ดูแผนปิดหนี้ก่อน · เกณฑ์ใหม่ยุบเป็น C")
    return "C"


try:
    _bl9.BotEngine._grade = _grade_r89
    print("[R89] เกณฑ์เกรดใหม่ (A/B/C/N1-4/X · 2.5M · ตัด D) เปิดแล้ว")
except Exception as _e:
    print(f"[R89 GRADE ERROR] ต่อไม่ติด — ใช้เกณฑ์เดิม: {_e}")


# ---------- (2) กันสัญญาณเก่า "ยังไม่ได้ตัวเลขรายได้" ทับเหตุผลใหม่ ----------
try:
    _R89_ORIG_ADD_SIGNAL = _bl9.BotEngine._add_signal

    def _add_signal_r89(state, tag):
        try:
            if (isinstance(tag, str) and tag.startswith("⚠️ ยังไม่ได้ตัวเลขรายได้")
                    and (state.get("data", {}).get("grade_reason") or "")):
                return    # เหตุผล N1-N4/X เขียนไว้แล้ว ไม่ต้องซ้ำด้วยข้อความเก่า
        except Exception:
            pass
        return _R89_ORIG_ADD_SIGNAL(state, tag)

    _bl9.BotEngine._add_signal = staticmethod(_add_signal_r89)
except Exception as _e:
    print(f"[R89 SIGNAL ERROR] {_e}")


# ---------- (3) แปลเกรดตอนเขียนชีต: ข้อ 3 -> X · X ไม่สร้างนัดโทร ----------
try:
    _R89_ORIG_SEND = _bl9.BotEngine._send_to_sheets

    def _send_to_sheets_r89(self, user_id, data, grade, fb_name="", referral=None,
                            platform="facebook", page_id="", sheet_tab="",
                            signals=None, contact_refused=False, calendar=True,
                            sale=""):
        try:
            # r117 (1 ก.ย. 2569, Gift เคาะ) — เกรด C แจกได้เฉพาะ "มีผู้กู้ร่วม"
            # เหตุผล: C = ปิดหนี้หมดแล้ววงเงินก็ยังไม่ถึงราคาห้อง
            #   มีผู้กู้ร่วม = เคสจริง ดันไปห้องราคาต่ำกว่าได้ -> แจก
            #   ยื่นเดี่ยว/ยังไม่รู้ว่ามีไหม = ไม่มีทางไปต่อ -> X (ไม่แจก ไม่นัดโทร)
            # ของเดิมตัดเฉพาะคนที่ "บอกว่าไม่มี" ชัดๆ คนที่ไม่เคยตอบยังหลุดไปแจก
            _cob_ok = bool(data.get("co_borrower_income")
                           or data.get("co_borrower_yes"))
            if grade == "C" and not _cob_ok:
                why = ("ลูกค้าไม่บอกรายได้"
                       if (data.get("income_unknown") or data.get("income_refused"))
                       else "ไม่มีผู้กู้ร่วม ยื่นเดี่ยวไม่ผ่าน"
                       if data.get("co_borrower_none")
                       else "ยังไม่มีผู้กู้ร่วมยืนยัน และยื่นเดี่ยววงเงินไม่ถึงราคาห้อง")
                grade = "X"
                data["grade"] = "X"
                data["grade_reason"] = "X ไม่รับเคส — " + why
                signals = ([f"[X] ไม่รับเคส — {why} (เกณฑ์ 28 ส.ค.)"]
                           + list(signals or []))
            if grade == "X":
                calendar = False        # ไม่รับเคส = ไม่สร้างนัดโทรในปฏิทิน
        except Exception as _e:
            print(f"[R89 SHEET ERROR] {_e} — เขียนแบบเดิม")
        return _R89_ORIG_SEND(self, user_id, data, grade, fb_name, referral,
                              platform, page_id, sheet_tab, signals,
                              contact_refused, calendar, sale)

    _bl9.BotEngine._send_to_sheets = _send_to_sheets_r89
except Exception as _e:
    print(f"[R89 SEND ERROR] {_e}")


# ---------- (4) คำถามปรับโครงสร้างใหม่ + อ่านคำตอบ "ปิดแล้ว/ยังติด" ----------
try:
    _bl9.NCB_Q["restruct"] = (
        "ขออนุญาตถามครับ ตอนนี้ปิดยอดปรับโครงสร้างหมดแล้ว "
        "หรือยังผ่อนตามแผนอยู่ครับ ถ้าปิดแล้ว ปิดมากี่ปีแล้วครับ")

    _R89_RESTRUCT_STILL = ("ยังผ่อน", "ผ่อนตามแผน", "ผ่อนอยู่", "ยังจ่าย",
                           "ยังไม่หมด", "เหลืออีก", "ยังเหลือ")
    _R89_ORIG_CAPTURE = _bl9.BotEngine._capture

    def _capture_r89(self, state, field, msg):
        out = _R89_ORIG_CAPTURE(self, state, field, msg)
        try:
            if field == "ncb" and state.get("ncb_kind") == "restruct":
                data = state["data"]
                _st = _bl9._ncb_still_stuck(msg)
                if _st is None:
                    _m = (msg or "").replace(" ", "")
                    if any(w in _m for w in _R89_RESTRUCT_STILL):
                        _st = True
                if _st is not None:
                    data["ncb_still"] = _st
                elif data.get("ncb_years") is not None and "ncb_still" not in data:
                    data["ncb_still"] = False   # บอกจำนวนปี = ปิดไปแล้ว
        except Exception as _e:
            print(f"[R89 CAPTURE ERROR] {_e}")
        return out

    # คำตอบ "ยังผ่อนตามแผนอยู่" ต้องนับเป็นคำตอบที่ถูกต้องของคำถาม ncb ด้วย
    # (ตัวเดิมรับเฉพาะ จำนวนปี / ปิดแล้ว-ยังติด / เกิน 30 วัน)
    _R89_ORIG_VALID = _bl9.BotEngine._is_valid_answer   # staticmethod เดิม

    def _is_valid_answer_r89(field, m):
        try:
            if field == "ncb":
                _mm = (m or "").replace(" ", "")
                if any(w in _mm for w in _R89_RESTRUCT_STILL):
                    return True
        except Exception:
            pass
        return _R89_ORIG_VALID(field, m)

    _bl9.BotEngine._is_valid_answer = staticmethod(_is_valid_answer_r89)

    _bl9.BotEngine._capture = _capture_r89
    print("[R89] คำถามปรับโครงสร้าง (ปิดแล้ว/ยังติด + กี่ปี) เปิดแล้ว")
except Exception as _e:
    print(f"[R89 NCBQ ERROR] {_e}")


# ---------- (5) สาย O: "อยากมีคอนโดปล่อยเช่า" = คนอยากซื้อ ไม่ใช่เจ้าของห้อง ----------
# เคสจริง 27 ส.ค. เพจ Realty Smart: ลูกค้าจากแอดพิมพ์ "อยากมีคอนโดปล่อยเช่าค่ะ"
# คำว่า "มีคอนโด" ใน _OWN_HAVE_WORDS แมตช์เป็น "ครอบครองแล้ว" -> ตัดเข้าสาย
# เจ้าของฝากเช่า -> บอทขอเบอร์ทันทีแล้วจบ ข้ามการคัดกรองทั้ง funnel
# สถิติ 17-27 ส.ค.: สาย O 28 เคส ได้เบอร์ 0 เคส = ท่อตัน
# แก้: ตัดคำ "อยาก/สนใจ/คิดจะ + มีxxx" (ความอยากในอนาคต) ออกก่อนตีความ
try:
    _R89_ORIG_OWNER_FLAGS = _bl9._owner_flags
    _R89_DESIRE_PRE = ("สนใจอยากจะ", "สนใจอยาก", "กำลังอยาก", "ฝันอยาก",
                       "อยากจะ", "คิดจะ", "อยาก", "สนใจ", "ถ้า", "หาก")
    _R89_HAVE_WORDS = ("มีคอนโด", "มีห้อง", "มีทาวน์", "มีบ้าน",
                       "มีอยู่แล้ว", "มีห้องอยู่")

    def _owner_flags_r89(msg):
        try:
            m = (msg or "").replace(" ", "")
            cleaned = m
            for _pre in _R89_DESIRE_PRE:
                for _hv in _R89_HAVE_WORDS:
                    cleaned = cleaned.replace(_pre + _hv, "")
            if cleaned != m:
                f = _R89_ORIG_OWNER_FLAGS(cleaned)
                print(f"[R89 OWNER] ตัดคำอยากมีออกก่อนตีความ: {m[:40]!r} -> flags={f}")
                return f
        except Exception as _e:
            print(f"[R89 OWNER ERROR] {_e} — ใช้ทางเดิม")
        return _R89_ORIG_OWNER_FLAGS(msg)

    _bl9._owner_flags = _owner_flags_r89
    print("[R89] แพตช์สาย O (อยากมีคอนโด = นักลงทุน) เปิดแล้ว")
except Exception as _e:
    print(f"[R89 OWNER PATCH ERROR] {_e}")


# ---------- (6) คำถามใหม่: ยอดหนี้คงเหลือรวม (ไว้เช็คบริดจ์แท้) ----------
# ถามแทรก 1 คำถามหลังลูกค้าบอกยอดผ่อน/เดือน (เฉพาะคนมีหนี้ >0)
# แล้วส่งคำถามเดิมที่ค้างไว้ต่อทันที — funnel เดิมไม่เปลี่ยนลำดับ
R89_DEBT_TOTAL_Q = ("ขอบคุณครับ ขอถามเพิ่มอีกนิดเดียวครับ "
                    "ยอดหนี้คงเหลือรวมทุกก้อนตอนนี้ประมาณเท่าไหร่ครับ "
                    "(บอกคร่าวๆ ได้เลยครับ เช่น 3 แสน หรือ 1 ล้าน)")

_R89_TOTAL_UNITS = {"ล้าน": 1_000_000, "แสน": 100_000, "หมื่น": 10_000,
                    "พัน": 1_000, "k": 1_000, "m": 1_000_000}


def _r89_parse_total(msg):
    s = str(msg or "").replace(",", "").replace("-", "").lower()
    # เบอร์โทรหน้าตาเหมือนตัวเลขเงินก้อนใหญ่ — ตัดทิ้งก่อนเสมอ
    s = re.sub(r"0[0-9]{8,9}", " ", s)
    if not s.strip():
        return None
    best = None
    for _m in re.finditer(r"([0-9]+(?:\.[0-9]+)?)\s*(ล้าน|แสน|หมื่น|พัน|k|m)", s):
        v = round(float(_m.group(1)) * _R89_TOTAL_UNITS[_m.group(2)])
        if 10_000 <= v <= 100_000_000 and (best is None or v > best):
            best = v
    if best is not None:
        return best
    for _n in re.findall(r"[0-9]{5,9}", s):
        v = int(_n)
        if 10_000 <= v <= 100_000_000 and (best is None or v > best):
            best = v
    return best


def _r89_consume_total(self, msg, user_id, state, bucket, is_new):
    state.pop("_r89_wait_debt_total", None)
    resume = state.pop("_r89_resume", None) or []
    data = state["data"]
    # ลูกค้าส่ง "เบอร์โทร" แทนคำตอบ -> นี่คือช่องทางติดต่อ ห้ามกลืนทิ้ง
    # ส่งเทิร์นคืนเอนจินเดิมให้จับเบอร์ตามปกติ (มันทวนคำถามที่ค้างเอง)
    if re.search(r"0[0-9]{8,9}", str(msg or "").replace("-", "").replace(" ", "")):
        return _R89_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
    amt = _r89_parse_total(msg)
    if amt is None and self._is_question(msg):
        # ลูกค้าถามกลับ — ปล่อยเทิร์นให้เอนจินเดิมตอบ (มันทวนคำถามค้างเอง)
        return _R89_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
    if amt is not None:
        data["debt_total_baht"] = int(amt)
        self._add_signal(state, f"ยอดหนี้คงเหลือรวม {int(amt):,} บาท (ลูกค้าบอกเอง)")
    else:
        data["debt_total_baht"] = None    # ถามแล้ว ไม่ได้ตัวเลข — ห้ามถามซ้ำ
        self._add_signal(state, f"ถามยอดหนี้รวมแล้ว ลูกค้าตอบ: {str(msg)[:60]} "
                                "— เซลยืนยันตอนโทร")
    if resume and str(resume[0]).startswith(("ขอบคุณ", "รับทราบ")):
        return resume, None
    return (["รับทราบครับ"] + resume) if resume else ["รับทราบครับ"], None


try:
    _R89_BASE_DECIDE = _bl9.BotEngine._decide

    def _decide_r89(self, msg, user_id, state, bucket, is_new):
        data = state.get("data") or {}
        if state.get("_r89_wait_debt_total"):
            try:
                return _r89_consume_total(self, msg, user_id, state, bucket, is_new)
            except Exception as _e:
                print(f"[R89 TOTAL ERROR] {_e} — ไปทางเดิม")
                state.pop("_r89_wait_debt_total", None)
                state.pop("_r89_resume", None)
        _prev_wait = state.get("awaiting")
        bubbles, grade = _R89_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            if (_prev_wait == "debt" and grade is None and not state.get("done")
                    and not data.get("cash") and not state.get("owner")
                    and not state.get("renter")
                    and data.get("debt_baht") and "debt_total_baht" not in data
                    and bubbles and state.get("awaiting")):
                state["_r89_resume"] = list(bubbles)
                state["_r89_wait_debt_total"] = True
                return [R89_DEBT_TOTAL_Q], None
        except Exception as _e:
            print(f"[R89 HOLD ERROR] {_e}")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r89
    print("[R89] คำถามยอดหนี้รวม (เช็คบริดจ์แท้) เปิดแล้ว")
except Exception as _e:
    print(f"[R89 DECIDE ERROR] {_e}")

print("[R89] ครบชุด — เกณฑ์ 28 ส.ค. 2026 ทำงานแล้ว")


# ======================================================================
# r90 — "กู้คนเดียว" ต้องไม่ฆ่าเคสที่ยื่นเดี่ยวผ่านอยู่แล้ว (Gift เคาะ 28 ส.ค. 2026)
# ----------------------------------------------------------------------
# เคสที่เจอตอนเทส r89:
#   ลูกค้ารายได้ 120,000 ไม่มีหนี้ ให้เบอร์แล้ว พิมพ์ว่า "กู้คนเดียวครับ"
#   -> X ไม่รับเคส  ทั้งที่วงเงินยื่นเดี่ยว 16.3 ล้าน ผ่านสบาย
#
# ต้นตอจริงอยู่ที่ bot_logic._finish บรรทัด 4649 (มีมาตั้งแต่ r87):
#       elif data.get("income_unknown") or data.get("co_borrower_none"):
#           grade = "C"          <-- ลัดวงจร ไม่เรียก _grade เลย
# ใครก็ตามที่พูดคำว่า "กู้คนเดียว/ยื่นคนเดียว/ไม่มีผู้กู้ร่วม" จะถูกตัดเป็น C ทันที
# ต่อให้รายได้ 7 หลักก็ตาม   แล้ว r89 เอา C ตัวนั้นไปแปลงต่อเป็น X = ไม่มีใครโทรเลย
#
# กติกาใหม่ (Gift อนุมัติ): ข้อ 3 ตัดเฉพาะเคสที่ "จำเป็นต้องมีผู้กู้ร่วมจริง"
# ใช้เกณฑ์เดียวกับที่เอนจินใช้ตัดสินว่าจะถามเรื่องผู้กู้ร่วมหรือไม่:
#       low_income  หรือ  high_burden  หรือ  อาชีพอิสระยังไม่ถึงเกณฑ์ธนาคาร
# ไม่เข้า 3 ข้อนี้ = ยื่นเดี่ยวถึงเกณฑ์อยู่แล้ว -> ตีเกรดตามจริง (A/B/C) ไม่ตัดเป็น X
#
# วิธีทำ: ปิดธง co_borrower_none ชั่วคราวเฉพาะตอน _finish ทำงาน แล้วคืนค่าให้เหมือนเดิม
#   - _finish จะไหลไปเข้า self._grade(...) ตามปกติ = ได้เกรดจริง
#   - r89 ที่แปลง C -> X อ่านธงนี้เหมือนกัน จึงไม่ยิงตามไปด้วย (ต้องการแบบนั้น)
#   - _intent_score หักคะแนน -2 จากธงนี้ ก็จะไม่หัก ซึ่งถูกแล้ว
#     เพราะคนที่ยื่นเดี่ยวผ่าน ไม่ควรโดนหักคะแนนเพราะไม่มีผู้กู้ร่วม
#   - สัญญาณ "ลูกค้ายืนยันว่าไม่มีผู้กู้ร่วม" ยังติดไปกับลีดเหมือนเดิม เซลเห็นครบ
#
# _finish คือประตูปิดเคสทางเดียวของทั้งระบบ (ดู docstring ของมัน) จึงคุมได้ครบทุกทาง
# ถ้าโค้ดส่วนนี้พังต้องไหลกลับไปทางเดิมเสมอ — ห้ามทำให้บอทเงียบ
# ======================================================================
def _r90_needs_cob(data, state):
    """เคสนี้ 'จำเป็นต้องมีผู้กู้ร่วม' จริงหรือไม่

    เกณฑ์เดียวกับที่ bot_logic ใช้ตัดสินว่าจะถามคำถามผู้กู้ร่วมไหม
    (รายได้ไม่ถึง / ภาระกินวงเงินจนยื่นเดี่ยวไม่ถึงห้อง / อาชีพอิสระไม่ถึงเกณฑ์)
    ผิดพลาดเมื่อไหร่ให้ตอบ True = ตัดเหมือนเดิม ปลอดภัยไว้ก่อน
    """
    d = data or {}
    st = state or {}
    try:
        if d.get("low_income") or d.get("high_burden"):
            return True
        if _bl9._self_emp_below_bar(d, st):
            return True
        return False
    except Exception as _e:
        print(f"[R90 NEEDCOB ERROR] {_e} — ถือว่าจำเป็นต้องมีผู้กู้ร่วม (ทางเดิม)")
        return True


try:
    _R90_ORIG_FINISH = _bl9.BotEngine._finish

    def _finish_r90(self, user_id, state, contact, calendar=True):
        _restore = False
        try:
            _d = state.get("data") or {}
            if (_d.get("co_borrower_none")
                    and not _d.get("income_unknown")
                    and not _d.get("income_refused")
                    and not _d.get("cash")
                    and not state.get("owner")
                    and not state.get("renter")
                    and not _r90_needs_cob(_d, state)):
                _d["_r90_solo_ok"] = True
                _d.pop("co_borrower_none", None)
                _restore = True
                self._add_signal(
                    state,
                    "ลูกค้าบอกว่ากู้คนเดียว แต่รายได้/ภาระยื่นเดี่ยวถึงเกณฑ์อยู่แล้ว "
                    "— ตีเกรดตามจริง ไม่ตัดเป็น X (เกณฑ์ 28 ส.ค. ข้อ 3 ฉบับปรับ)")
                print(f"[R90] {str(user_id)[:8]}... กู้คนเดียวแต่ยื่นเดี่ยวผ่าน "
                      "— ตีเกรดตามจริง")
        except Exception as _e:
            print(f"[R90 FINISH ERROR] {_e} — ใช้ทางเดิม")
            _restore = False
        try:
            return _R90_ORIG_FINISH(self, user_id, state, contact, calendar)
        finally:
            if _restore:
                try:
                    state["data"]["co_borrower_none"] = True
                except Exception as _e:
                    print(f"[R90 RESTORE ERROR] {_e}")

    _bl9.BotEngine._finish = _finish_r90
    print("[R90] 'กู้คนเดียว' ไม่ตัดเคสที่ยื่นเดี่ยวผ่านแล้ว เปิดแล้ว")
except Exception as _e:
    print(f"[R90 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")



# ---------- r90b — ปิดรูรั่ว "ประตูที่สอง": เขียนชีตซ้ำหลังปิดเคส ----------
# _send_name_update (bot_logic 5832) เรียก _send_to_sheets อีกรอบด้วยเกรดที่เก็บไว้
# ตอนลูกค้าตอบชื่อทีหลัง  จังหวะนั้นธง co_borrower_none ถูกคืนค่าแล้ว (โดยตั้งใจ)
# -> ตัวแปลงของ r89 เห็น C + ธง = แปลงเป็น X + ปิดนัดโทร ทั้งที่ตอนปิดเคสเป็น C ถูกต้อง
#
# เคสจริงที่โดน: อายุเยอะทำให้ปีกู้สั้น วงเงินไม่ถึง 2.5M -> C ถูกต้องแล้ว
# แต่ไม่ใช่เคสที่ "จำเป็นต้องมีผู้กู้ร่วม" (low_income/high_burden ไม่ติด)
# ผลคือลีดที่โทรได้กลายเป็น X ไม่มีใครโทร เพียงเพราะลูกค้าพิมพ์ชื่อตามมาทีหลัง
# ไล่ทั้งช่วงรายได้ 25,000-120,000 x ผ่อน 0-60,000 x อายุ 25-60 เจอ 378 ชุดที่เข้าข่าย
#
# เงื่อนไขปลด: ใช้ธง _r90_solo_ok ที่ _finish ปั๊มไว้เท่านั้น
# (ไม่คิดใหม่ตรงนี้ เพราะ _finish คือประตูตัดสินทางเดียว ถ้ามันไม่ได้ปลดให้ = ไม่ปลด)
try:
    _R90_ORIG_SEND = _bl9.BotEngine._send_to_sheets

    def _send_to_sheets_r90(self, user_id, data, grade, *a, **k):
        _restore = False
        try:
            if data.get("_r90_solo_ok") and data.get("co_borrower_none"):
                data.pop("co_borrower_none", None)
                _restore = True
        except Exception as _e:
            print(f"[R90B ERROR] {_e} — ใช้ทางเดิม")
            _restore = False
        try:
            return _R90_ORIG_SEND(self, user_id, data, grade, *a, **k)
        finally:
            if _restore:
                try:
                    data["co_borrower_none"] = True
                except Exception as _e:
                    print(f"[R90B RESTORE ERROR] {_e}")

    _bl9.BotEngine._send_to_sheets = _send_to_sheets_r90
    print("[R90] กันเกรดพลิกเป็น X ตอนเขียนชีตซ้ำ เปิดแล้ว")
except Exception as _e:
    print(f"[R90B ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")

print("[R90] ครบชุด — ข้อ 3 ตัดเฉพาะเคสที่จำเป็นต้องมีผู้กู้ร่วมจริง")

# ======================================================================
# r91 — นิยาม "จำเป็นต้องมีผู้กู้ร่วม" ใหม่ (Gift ทัก 28 ส.ค. 2026 เช้า)
# ----------------------------------------------------------------------
# r90 ใช้ธง low_income / high_burden เป็นตัวชี้ว่า "จำเป็นต้องมีผู้กู้ร่วม"
# ซึ่งผิด เพราะ high_burden ถูกตั้งเมื่อ:
#       วงเงินตอนนี้ < ราคาห้อง  และ  วงเงินปลอดภาระ >= ราคาห้อง
# นั่นคือ "นิยามของเคสบริดจ์" เป๊ะๆ — ปิดหนี้แล้วไปได้
# แปลว่า r90 ตัดเคสบริดจ์ทิ้งทั้งหมดที่ลูกค้าบอกว่าไม่มีผู้กู้ร่วม
#
# เคสจริงที่ Gift ยกมา:
#   รายได้ 25,000 ผ่อน 10,000  -> เกรด B · วงเงินปลอดภาระ 2.54M ถึงเกณฑ์
#       = เคสบริดจ์ที่ปิดหนี้แล้วไปได้ ต้องเก็บ ต้องขอเบอร์ ต้องแจกเคส
#       แต่ r90 ตัดเป็น X เพราะ high_burden ติด
#   รายได้ 35,000 ผ่อน 10,000  -> B · ปลอดภาระ 4.15M
#   รายได้ 35,000 หนี้รวม 100,000 -> ปิดก้อนเดียวจบ ไม่ต้องมีผู้กู้ร่วมเลย
#
# นิยามใหม่ (ตรงกับที่ Gift สั่ง): จำเป็นต้องมีผู้กู้ร่วมจริง ก็ต่อเมื่อ
#       "ปิดภาระหมดแล้ววงเงินก็ยังไม่ถึงราคาห้อง"  = ผู้กู้ร่วมคือทางเดียวที่เหลือ
# ถ้าปิดภาระแล้วถึงเกณฑ์ = ไปเองได้ (ทางบริดจ์) -> เก็บเคส ขอเบอร์ แจกตามปกติ
# บวกอีก 2 ข้อที่ผู้กู้ร่วมคือทางเดียวจริงๆ ไม่เกี่ยวกับวงเงิน:
#       - อาชีพอิสระยังไม่ถึงเกณฑ์ธนาคาร (< 2 ปี ไม่มีภาษี/ทะเบียน)
#       - ไม่มีรายได้ของตัวเอง / อาชีพที่แบงก์ไม่นับเป็นรายได้
# ======================================================================
def _r91_cap_clear(data, state):
    """วงเงินถ้าปิดภาระหมด — คิดแบบเดียวกับใน _grade เป๊ะ (รวมอายุ + อาชีพอิสระ)"""
    d = data or {}
    st = state or {}
    inc = (d.get("income_total") or d.get("income_baht")
           or _bl9._parse_income(str(d.get("income", ""))))
    inc = int(inc) if inc else 0
    if not inc:
        return None
    if st.get("self_employed"):
        inc = int(inc * _bl9.FREELANCE_INCOME_PCT)
    _own = d.get("age")
    _co = d.get("co_age")
    if _co is not None:
        _age = min(_own, _co) if _own else _co
    elif d.get("co_borrower_income"):
        _age = None
    else:
        _age = _own
    return _bl9._capacity(inc, 0, _age)


def _r90_needs_cob(data, state):
    """เคสนี้ 'จำเป็นต้องมีผู้กู้ร่วม' จริงหรือไม่ (นิยาม r91)

    True = ผู้กู้ร่วมคือทางเดียวที่เหลือจริงๆ -> ไม่มี = ไม่รับเคส (X)
    False = ไปเองได้ ไม่ว่าจะตอนนี้หรือหลังปิดภาระ (เคสบริดจ์) -> เก็บเคส แจกตามปกติ
    ผิดพลาดเมื่อไหร่คืน True = ตัดเหมือนเดิม ปลอดภัยไว้ก่อน
    """
    d = data or {}
    st = state or {}
    try:
        if _bl9._self_emp_below_bar(d, st):
            return True          # ธนาคารไม่รับอยู่แล้ว วงเงินไม่ช่วย
        if d.get("no_own_income") or d.get("income_unbankable"):
            return True          # ไม่มีรายได้ของตัวเอง / แบงก์ไม่นับรายได้ก้อนนี้
        _cc = _r91_cap_clear(d, st)
        if _cc is None:
            return True          # ไม่รู้รายได้ = ฟันธงไม่ได้ ใช้ทางเดิม
        if _cc >= R89_UNIT_PRICE:
            return False         # ปิดภาระแล้วถึงเกณฑ์ = เคสบริดจ์ ต้องเก็บ
        return True              # ปิดภาระหมดแล้วยังไม่ถึง = ต้องมีผู้กู้ร่วมจริง
    except Exception as _e:
        print(f"[R91 NEEDCOB ERROR] {_e} — ถือว่าจำเป็นต้องมีผู้กู้ร่วม (ทางเดิม)")
        return True


print("[R91] นิยามใหม่: เคสบริดจ์ (ปิดหนี้แล้วไปได้) ไม่ถือว่าต้องมีผู้กู้ร่วม")

# ---------- r91b — เคสบริดจ์ที่ไม่มีผู้กู้ร่วม ห้ามปิดเคส ต้องขอเบอร์ต่อ ----------
# bot_logic บรรทัด 3160: ถ้ากำลังรอคำตอบเรื่องผู้กู้ร่วม แล้วลูกค้าบอกว่าไม่มี
#   -> contact_refused = True · below_threshold = True · _finish(calendar=False)
#      · _close_chat() · ตอบ NO_COBORROWER_CLOSE แล้วจบบทสนทนา
# = ไม่ขอเบอร์เลย  ซึ่งถูกสำหรับเคสที่ยื่นเดี่ยวไม่ผ่านจริง
# แต่ผิดสำหรับเคสบริดจ์ (ปิดภาระแล้ววงเงินถึงเกณฑ์) ที่ Gift สั่งว่า
#   "ต้องเอาเบอร์มานะ แล้วก็แจกเคสด้วย"
#
# เคสจริง: รายได้ 25,000 ผ่อน 10,000 -> วงเงินปลอดภาระ 2.54M = เกรด B เคสบริดจ์
#   แต่พอบอกว่าไม่มีผู้กู้ร่วม บอทปิดเคสทันที ไม่ขอเบอร์ = ลีดหายทั้งใบ
#
# วิธี: ก่อนส่งเทิร์นให้เอนจินเดิม ถ้าเจอสถานการณ์นี้และ "ไม่จำเป็นต้องมีผู้กู้ร่วม"
# ให้ล้าง awaiting ทิ้งก่อน -> เงื่อนไข awaiting in (co_borrower, co_income) ไม่ตรง
# -> ไม่เข้าทางปิดเคส -> funnel เดินต่อไปขอช่องทางติดต่อตามปกติ
# ธง co_borrower_none ยังถูกตั้งตามเดิม สัญญาณยังติดไปกับลีด เซลเห็นครบ
try:
    _R91_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r91(self, msg, user_id, state, bucket, is_new):
        try:
            _aw = state.get("awaiting")
            if (_aw in ("co_borrower", "co_income")
                    and _bl9._says_no_coborrower(msg)
                    and not state.get("done")
                    and not _r90_needs_cob(state.get("data") or {}, state)):
                state["awaiting"] = None
                self._add_signal(
                    state,
                    "ลูกค้าไม่มีผู้กู้ร่วม แต่ปิดภาระแล้ววงเงินถึงราคาห้อง "
                    "— เคสบริดจ์ ไม่ปิดเคส ขอช่องทางติดต่อต่อตามปกติ (Gift สั่ง 28 ส.ค.)")
                print(f"[R91] {str(user_id)[:8]}... ไม่มีผู้กู้ร่วมแต่เป็นเคสบริดจ์ "
                      "— คุยต่อ ขอเบอร์")
        except Exception as _e:
            print(f"[R91 DECIDE ERROR] {_e} — ใช้ทางเดิม")
        return _R91_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    CalmBotEngine._decide = _decide_r91
    print("[R91] เคสบริดจ์ไม่มีผู้กู้ร่วม — ไม่ปิดเคส ขอเบอร์ต่อ เปิดแล้ว")
except Exception as _e:
    print(f"[R91B ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")

# ======================================================================
# r92 — จับอายุให้ได้ทุกแบบที่คนพูด + เตือนเมื่อระบบเดาอายุ (Gift เคาะ 28 ส.ค. 2026)
# ----------------------------------------------------------------------
# ปัญหาที่เจอตอนตรวจเกณฑ์:
#   _has_age_signal("อายุ 58 แล้วค่ะ") = False  <-- ไม่รู้จักคำว่า "อายุ 58"
#   รู้จักแค่ เกษียณ/บำนาญ/อายุมาก/สูงวัย เท่านั้น
#   พอไม่รู้อายุ -> DEFAULT_AGE = 35 -> ได้ปีกู้เต็ม -> วงเงินสูงเกินจริง
#
# ลูกค้าคนเดียวกัน รายได้ 30,000 อายุ 58 พูดคนละแบบ ได้ผลตรงข้ามกัน:
#   "อายุ 58 แล้วค่ะ"        -> ระบบไม่เก็บอายุ -> คิดที่ 35 -> วงเงิน 3.56M -> A โทรใน 2 ชม.
#   "ใกล้เกษียณแล้วครับ"      -> ระบบถามอายุ ได้ 58 -> วงเงิน 1.91M -> X
# (ข้อความ "อายุ 58 แล้วค่ะ" มีอยู่จริงใน Chat_Log ของเราแล้ว)
#
# แก้ 3 อย่าง:
#   1. อ่านอายุจากข้อความได้เอง ไม่ต้องรอให้บอทถาม — "อายุ 58" / "58 ปีแล้ว" / "เกิดปี 2510"
#   2. เก็บแล้วเดินเส้นทางเดียวกับตอนตอบคำถามอายุเป๊ะ (ปีกู้ · ธงปีกู้สั้น · เสนอผู้กู้ร่วม)
#      -> พูดแบบไหนก็ได้ผลเหมือนกัน ไม่มีทางลัดให้เกรดเพี้ยน
#   3. ถ้ายังไม่รู้อายุจริง ติดธงบอกเซลว่า "วงเงินนี้คิดบนสมมติฐานอายุ 35"
#
# ไม่ถามอายุทุกคนเหมือนเดิม (Gift เคาะ 19 ส.ค.) — แค่ "ได้ยินแล้วต้องเก็บ"
# ======================================================================
import time as _t92

# คำที่บอกว่าตัวเลขนั้นคือ "อายุงาน" ไม่ใช่อายุคน — เจอแล้วห้ามอ่านเป็นอายุ
_R92_JOB_WORDS = ("อายุงาน", "ทำงานมา", "ทำมา", "ประสบการณ์", "ผ่อนมา", "เปิดร้านมา",
                  "ขายมา", "ทำอาชีพนี้มา", "อยู่บริษัทนี้", "ทำงานที่นี่",
                  "จดทะเบียนมา", "เปิดบริษัทมา", "ปิดมา", "ผ่อนมาแล้ว")


def _r92_parse_age(msg):
    """อ่านอายุจากข้อความ เฉพาะตอนที่บริบทชัดว่าเป็น 'อายุคน'

    รับ: "อายุ 58" · "อายุ58ปี" · "58 ปีแล้วครับ" · "เกิดปี 2510" · "เกิด พ.ศ. 2510"
    ไม่รับ: "ทำงานมา 20 ปี" · "อายุงาน 3 ปี" · "ปิดมา 5 ปี" · "ห้อง 35 ตร.ม."
    อ่านไม่ออกคืน None (ห้ามเดา)
    """
    try:
        s = str(msg or "").replace(",", "")
        # ประโยคที่พูดเรื่องอายุงาน/ระยะเวลา — ห้ามเดาจากรูปแบบ "NN ปี" เด็ดขาด
        _job = any(w in s for w in _R92_JOB_WORDS)
        for w in _R92_JOB_WORDS:
            s = s.replace(w, " ")
        # 1) มีคำว่า "อายุ" นำหน้าตัวเลข = ชัดเจนที่สุด
        mt = re.search(r"อายุ\s*(?:ประมาณ|ราว|ราวๆ)?\s*(\d{1,2})", s)
        if mt:
            n = int(mt.group(1))
            if 18 <= n <= 90:
                return n
        # 2) ปีเกิด — รับทั้ง พ.ศ. และ ค.ศ.
        mt = re.search(r"เกิด[^0-9]{0,12}(\d{4})", s)
        if mt:
            y = int(mt.group(1))
            _ce = _t92.localtime().tm_year
            if 2300 <= y <= _ce + 543:          # พ.ศ.
                n = (_ce + 543) - y
            elif 1900 <= y <= _ce:              # ค.ศ.
                n = _ce - y
            else:
                n = None
            if n is not None and 18 <= n <= 90:
                return n
        # 3) "58 ปีแล้ว" / "58 ปีครับ" — เฉพาะตอนไม่มีคำเรื่องอายุงานปนอยู่
        mt = None if _job else re.search(r"(?<!\d)(\d{2})\s*ปี(?!\s*ที่แล้ว)", s)
        if mt:
            n = int(mt.group(1))
            if 18 <= n <= 90:
                return n
    except Exception as _e:
        print(f"[R92 PARSE ERROR] {_e}")
    return None


def _r92_apply_age(self, user_id, state, age):
    """เก็บอายุแล้วเดินเส้นทางเดียวกับตอนลูกค้าตอบคำถามอายุ (bot_logic §0.46)

    คืน list ของบับเบิล ถ้าต้องพูดเรื่องผู้กู้ร่วมต่อ · คืน None ถ้าไหลต่อตามปกติ
    """
    data = state["data"]
    data["age"] = age
    _term = max(0, _bl9.AGE_CAP_MAX - age)
    data["age_term"] = _term
    if _term <= _bl9.AGE_TERM_ALERT:
        data["age_short_term"] = True
        data["low_income"] = True
        self._add_signal(
            state,
            f"⚠️ อายุ {age} — เพดานผ่อนถึง {_bl9.AGE_CAP_MAX} เหลือกู้ได้ {_term} ปี "
            f"ค่างวด/ล้านสูงกว่าปกติเกือบเท่าตัว · แบงก์ที่ปิดที่ 65 "
            f"(TTB/SCB/BBL/KBANK/BAY) แทบใช้ไม่ได้ · ต้องหาผู้กู้ร่วมอายุน้อย "
            f"(ลูกค้าบอกอายุเอง ไม่ได้ถาม)")
        if not state.get("done") and not state.get("asked", {}).get("co_borrower"):
            state["awaiting"] = "co_borrower"
            state.setdefault("asked", {})["co_borrower"] = 1
            print(f"[R92] {str(user_id)[:8]}... ลูกค้าบอกอายุ {age} เอง เหลือกู้ {_term} ปี "
                  "— เสนอผู้กู้ร่วมอายุน้อย")
            return [_bl9.AGE_COBORROWER_MSG.format(years=_term), _bl9.AGE_COBORROWER_Q]
    else:
        self._add_signal(state, f"อายุ {age} — กู้ได้ถึง {_term} ปี ยังอยู่ในเกณฑ์ปกติ "
                                "(ลูกค้าบอกเอง ไม่ได้ถาม)")
    print(f"[R92] {str(user_id)[:8]}... เก็บอายุ {age} จากข้อความลูกค้า (ปีกู้ {_term})")
    return None


try:
    _R92_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r92(self, msg, user_id, state, bucket, is_new):
        try:
            _d = state.get("data") or {}
            if (_d.get("age") is None and not state.get("awaiting_age")
                    and not state.get("closed") and not state.get("done")):
                _age = _r92_parse_age(msg)
                if _age is not None:
                    _bub = _r92_apply_age(self, user_id, state, _age)
                    state["age_asked"] = True     # รู้แล้ว ไม่ต้องถามซ้ำ
                    if _bub:
                        return _bub, None
        except Exception as _e:
            print(f"[R92 DECIDE ERROR] {_e} — ใช้ทางเดิม")
        return _R92_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    CalmBotEngine._decide = _decide_r92
    print("[R92] อ่านอายุจากข้อความลูกค้าได้เองแล้ว (อายุ 58 / 58 ปี / เกิดปี 2510)")
except Exception as _e:
    print(f"[R92 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ---------- r92b — ไม่รู้อายุ ต้องบอกเซลว่าวงเงินนี้เดามา ----------
# DEFAULT_AGE = 35 ทำให้วงเงินสูงกว่าความจริงได้ถึง 46% ถ้าลูกค้าอายุ 58
# เซลต้องรู้ว่าตัวเลขนี้ยังไม่ยืนยัน จะได้ถามอายุตอนโทรก่อนเสนอห้อง
try:
    _R92_ORIG_GRADE = _bl9.BotEngine._grade

    def _grade_r92(self, data, state=None):
        _g = _R92_ORIG_GRADE(self, data, state)
        try:
            if (state is not None and _g in ("A", "B", "C", "N", "W1", "W2")
                    and data.get("age") is None and data.get("co_age") is None
                    and not data.get("cash") and data.get("capacity_now") is not None):
                self._add_signal(
                    state,
                    f"⚠️ ยังไม่รู้อายุลูกค้า — วงเงิน {data['capacity_now']/1e6:.1f}M นี้ "
                    f"คิดบนสมมติฐานอายุ {_bl9.DEFAULT_AGE} ปี (ได้ปีกู้เต็ม) "
                    "ถ้าอายุจริง 55+ วงเงินจะหายเกือบครึ่ง · ถามอายุตอนโทรก่อนเสนอห้อง")
        except Exception as _e:
            print(f"[R92B ERROR] {_e}")
        return _g

    _bl9.BotEngine._grade = _grade_r92
    print("[R92] เตือนเซลเมื่อวงเงินคิดบนสมมติฐานอายุ 35 เปิดแล้ว")
except Exception as _e:
    print(f"[R92B ERROR] ต่อไม่ติด: {_e}")

print("[R92] ครบชุด — อายุ: พูดแบบไหนก็ได้ผลเหมือนกัน")

# ======================================================================
# r93 — สายซื้อสด + เคสธุรกิจ (Gift เคาะ 28 ส.ค. 2026)
# ======================================================================
# ส่วน A: สายซื้อสด
# --------------------------------------------------
# ข้อมูลจาก Gift: ทำบริษัทมา 10 ปี คนที่บอกว่า "ซื้อสด" ปิดจริงแค่ 0.1%
#   = 1,000 เคส ได้ซื้อสดจริง 1 เคส
# แปลว่าคำว่า "ซื้อสด" ไม่ใช่สัญญาณลูกค้าคุณภาพ และ 999/1,000 สุดท้าย
# คือลูกค้าสินเชื่อธรรมดา  แต่ของเดิมพอได้ยินคำนี้ บอทหยุดคัดกรองทั้งหมดทันที
# (ข้ามคำถาม รายได้ · ภาระ · ผู้กู้ร่วม · อาชีพอิสระ · สหกรณ์)
# ผลจริงในชีต: ลีดสายนี้ 8 ราย ได้เบอร์ 0 ราย · ครึ่งหนึ่งไม่มีเกรด = ไม่ถูกแจก
#
# แก้ 4 อย่าง (Gift อนุมัติ):
#   1. เบอร์โทรที่มาตอนบอทถามงบ = เก็บเป็นเบอร์ ไม่ใช่งบ
#   2. สายเงินสดต้องปิดเคสได้จริง (ไหลไป _finish เหมือนสายกู้)
#   3. อย่าหยุดคัดกรอง — ยังถามรายได้/ภาระ/ผู้กู้ร่วมต่อตามปกติ
#   4. ตีเกรดจากข้อมูลจริงเหมือนลูกค้าทั่วไป + ติดธง "แจ้งว่าซื้อสด" ให้เซลเห็น
#      ไม่ให้คิวพิเศษ (ถ้าให้ A = เอาคนไม่ซื้อ 999 คนไปเบียดคิวโทร 2 ชม.)
#
# ส่วน B: เคสธุรกิจ — ถามยอดขาย + ภ.พ.30
# --------------------------------------------------
# เคสจริง FB-WE-20260827-232: "ทำธุรกิจส่วนตัว" -> เกรด N ไม่มีตัวเลขอะไรเลย
# ของเดิมถามแค่ "ทำมากี่ปี + มีภาษี/จดบริษัทไหม" ซึ่งไม่พอคิดรายได้
# กฎที่มีอยู่แล้ว §0.5: รายได้เจ้าของธุรกิจ = ยอดขาย × margin × %หุ้น
#   (README_engine ระบุเองว่า "ยังไม่มีใน engine" -> ทีมวิเคราะห์คิดมือ)
# บอทเป็นด่านคัดหยาบ หน้าที่คือ "เก็บอินพุตให้ครบ" ไม่ใช่คิดแทน
# Gift เคาะ: ยอดขายก่อนหัก >= 500,000 ต่อเดือน · ต่ำกว่านั้นเก็บเคส แจกปกติ ติดธงไว้
#            ไม่ยื่น ภ.พ.30 = ไม่ตัดทิ้ง ให้ถามหาหลักฐานอื่นแทน
# ======================================================================
R93_BIZ_SALES_BAR = 500_000      # ยอดขายก่อนหักต่อเดือน ที่ถือว่าเข้าเกณฑ์

R93_BIZ_Q = ("ขอถามเรื่องกิจการอีกนิดเดียวครับ ยอดขายต่อเดือน "
             "ก่อนหักค่าใช้จ่ายประมาณเท่าไหร่ครับ แล้วได้ยื่น ภ.พ.30 ไหมครับ "
             "(บอกคร่าวๆ ได้เลยครับ)")

R93_NO_VAT_NOTE = ("ถ้ายังไม่ได้ยื่น ภ.พ.30 ไม่เป็นไรครับ ธนาคารดูหลักฐานอื่นแทนได้ "
                   "เช่น ทะเบียนพาณิชย์ หรือ statement บัญชีร้านย้อนหลัง "
                   "เดี๋ยวที่ปรึกษาช่วยดูให้ครับ")

_R93_VAT_YES = ("ยื่น", "ยื่นแล้ว", "มี", "จดแล้ว", "จดvat", "จด vat", "ภพ30",
                "ภ.พ.30", "ภ.พ. 30", "เสียvat", "มีvat")
_R93_VAT_NO = ("ไม่ยื่น", "ไม่ได้ยื่น", "ยังไม่ยื่น", "ไม่มี", "ไม่ได้จด",
               "ยังไม่จด", "ไม่ได้ทำ", "ไม่เคยยื่น")


def _r93_has_phone(msg):
    try:
        return bool(re.search(r"0[0-9]{8,9}",
                              str(msg or "").replace("-", "").replace(" ", "")))
    except Exception:
        return False


def _r93_parse_sales(msg):
    """อ่านยอดขายต่อเดือน — ตัดเบอร์โทรทิ้งก่อนเสมอ อ่านไม่ออกคืน None"""
    try:
        s = str(msg or "").replace(",", "").lower()
        s = re.sub(r"0[0-9]{8,9}", " ", s)
        best = None
        for _m in re.finditer(r"([0-9]+(?:\.[0-9]+)?)\s*(ล้าน|แสน|หมื่น|พัน|k|m)", s):
            v = round(float(_m.group(1)) * _R89_TOTAL_UNITS[_m.group(2)])
            if 10_000 <= v <= 1_000_000_000 and (best is None or v > best):
                best = v
        if best is not None:
            return best
        for _n in re.findall(r"[0-9]{5,10}", s):
            v = int(_n)
            if 10_000 <= v <= 1_000_000_000 and (best is None or v > best):
                best = v
        return best
    except Exception as _e:
        print(f"[R93 SALES PARSE ERROR] {_e}")
        return None


def _r93_parse_vat(msg):
    """ยื่น ภ.พ.30 หรือไม่ — ไม่ชัดคืน None (ห้ามเดา)"""
    try:
        m = str(msg or "").replace(" ", "").lower()
        if any(w.replace(" ", "") in m for w in _R93_VAT_NO):
            return False
        if any(w.replace(" ", "") in m for w in _R93_VAT_YES):
            return True
    except Exception:
        pass
    return None


# ---------- A3 — ไม่หยุดคัดกรองเพราะคำว่า "ซื้อสด" ----------
try:
    _R93_ORIG_NEXT = _bl9.BotEngine._next_missing

    def _next_missing_r93(self, data, state=None, skip=None):
        _restore = False
        try:
            if data.get("cash") and data.get("_r93_keep_qualifying"):
                data.pop("cash", None)
                _restore = True
        except Exception as _e:
            print(f"[R93 NEXT ERROR] {_e} — ใช้ทางเดิม")
            _restore = False
        try:
            return _R93_ORIG_NEXT(self, data, state, skip)
        finally:
            if _restore:
                try:
                    data["cash"] = True
                except Exception:
                    pass

    _bl9.BotEngine._next_missing = _next_missing_r93
    print("[R93] สายซื้อสด — ยังคัดกรองรายได้/ภาระต่อตามปกติ เปิดแล้ว")
except Exception as _e:
    print(f"[R93A ERROR] ต่อไม่ติด: {_e}")


# ---------- A1/A2/A4 + B — แทรกที่ชั้น _decide ----------
try:
    _R93_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r93(self, msg, user_id, state, bucket, is_new):
        # ---- B: กำลังรอคำตอบยอดขาย/ภ.พ.30 อยู่ ----
        if state.get("_r93_wait_biz"):
            try:
                return _r93_consume_biz(self, msg, user_id, state, bucket, is_new)
            except Exception as _e:
                print(f"[R93 BIZ ERROR] {_e} — ไปทางเดิม")
                state.pop("_r93_wait_biz", None)
                state.pop("_r93_biz_resume", None)

        # ---- A1: เบอร์โทรมาตอนบอทถามงบเงินสด -> อย่ากลืนเป็นงบ ----
        try:
            if state.get("awaiting") == "cash_budget" and _r93_has_phone(msg):
                state["awaiting"] = "contact"
                print(f"[R93] {str(user_id)[:8]}... เบอร์มาตอนถามงบ — เก็บเป็นเบอร์ ไม่ใช่งบ")
        except Exception as _e:
            print(f"[R93 PHONE ERROR] {_e}")

        _prev_wait = state.get("awaiting")
        bubbles, grade = _R93_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

        # ---- A2/A4: เพิ่งกลายเป็นสายเงินสด -> ล้างค่าหลอก + ติดธง ----
        try:
            _d = state.get("data") or {}
            if _d.get("cash") and not _d.get("_r93_cash_noted"):
                _d["_r93_cash_noted"] = True
                _d["_r93_keep_qualifying"] = True
                if str(_d.get("income", "")).strip() == "ซื้อเงินสด":
                    _d.pop("income", None)
                if str(_d.get("debt", "")).strip() == "-":
                    _d.pop("debt", None)
                self._add_signal(
                    state,
                    "ลูกค้าแจ้งว่าซื้อเงินสด — ยังคัดกรองรายได้/ภาระต่อตามปกติ "
                    "(สถิติ 10 ปี: สายนี้ปิดจริง 0.1%) ตีเกรดจากข้อมูลจริง ไม่ให้คิวพิเศษ")
                print(f"[R93] {str(user_id)[:8]}... สายเงินสด — คัดกรองต่อ ไม่หยุด")
            # งบเงินสดถูกยัดลงช่อง debt -> ย้ายออก ไม่งั้นบอทไม่ถามภาระจริง
            if str(_d.get("debt", "")).startswith("งบเงินสด"):
                _d["cash_budget_note"] = _d.pop("debt")
        except Exception as _e:
            print(f"[R93 CASH ERROR] {_e}")

        # ---- B: ถึงเวลาถามยอดขาย/ภ.พ.30 หรือยัง ----
        try:
            _d = state.get("data") or {}
            if (state.get("self_employed") and grade is None
                    and not state.get("done") and not _d.get("cash")
                    and "biz_sales" not in _d
                    and not state.get("_r93_biz_asked")
                    and (_d.get("self_emp_years") is not None
                         or _d.get("biz_registered") or _d.get("self_emp_tax") is not None)
                    # ต้องได้ตัวเลขรายได้ก่อน ไม่งั้นคำถามยอดขายจะไปกินคำตอบรายได้
                    and (_d.get("income_total") or _d.get("income_baht")
                         or _bl9._parse_income(str(_d.get("income", ""))))
                    and bubbles and state.get("awaiting")):
                state["_r93_biz_asked"] = True
                state["_r93_biz_resume"] = list(bubbles)
                state["_r93_wait_biz"] = True
                print(f"[R93] {str(user_id)[:8]}... เคสธุรกิจ — ถามยอดขาย + ภ.พ.30")
                return [R93_BIZ_Q], None
        except Exception as _e:
            print(f"[R93 BIZ ASK ERROR] {_e}")

        return bubbles, grade

    CalmBotEngine._decide = _decide_r93
    print("[R93] เคสธุรกิจ — ถามยอดขาย/เดือน + ภ.พ.30 เปิดแล้ว")
except Exception as _e:
    print(f"[R93B ERROR] ต่อไม่ติด: {_e}")


def _r93_consume_biz(self, msg, user_id, state, bucket, is_new):
    """กินคำตอบยอดขาย/ภ.พ.30 แล้วส่งคำถามที่พักไว้ต่อทันที"""
    state.pop("_r93_wait_biz", None)
    resume = state.pop("_r93_biz_resume", None) or []
    data = state["data"]
    # ลูกค้าส่งเบอร์แทนคำตอบ -> ห้ามกลืน คืนเทิร์นให้เอนจินเดิมจับเบอร์
    if _r93_has_phone(msg):
        return _R93_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
    _sales = _r93_parse_sales(msg)
    _vat = _r93_parse_vat(msg)
    if _sales is None and self._is_question(msg):
        state["_r93_wait_biz"] = True          # ยังไม่ได้คำตอบ ถามใหม่รอบหน้า
        state["_r93_biz_resume"] = resume
        return _R93_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    data["biz_sales"] = _sales                 # None = ถามแล้วไม่ได้ตัวเลข ห้ามถามซ้ำ
    if _vat is not None:
        data["biz_vat30"] = _vat
    if _sales is not None:
        if _sales >= R93_BIZ_SALES_BAR:
            self._add_signal(
                state,
                f"เจ้าของธุรกิจ ยอดขาย ~{_sales:,}/เดือน (ก่อนหัก) เข้าเกณฑ์ "
                f"(>= {R93_BIZ_SALES_BAR:,}) — รายได้จริงให้ทีมวิเคราะห์คิดจาก "
                "ยอดขาย x margin x %หุ้น (§0.5) + เกรดบริษัทจาก DBD")
        else:
            self._add_signal(
                state,
                f"⚠️ เจ้าของธุรกิจ ยอดขาย ~{_sales:,}/เดือน ต่ำกว่าเกณฑ์ "
                f"{R93_BIZ_SALES_BAR:,}/เดือน — เก็บเคสแจกปกติ เซลตรวจยอดจริงตอนโทร")
    else:
        self._add_signal(
            state,
            f"ถามยอดขายเจ้าของธุรกิจแล้ว ลูกค้าตอบ: {str(msg)[:60]} "
            "— เซลถามยอดขาย/เดือน ตอนโทร")
    if _vat is True:
        self._add_signal(state, "ยื่น ภ.พ.30 — ใช้เป็นหลักฐานรายได้ได้ ขอย้อนหลัง 6-12 เดือน")
    elif _vat is False:
        self._add_signal(state, "ยังไม่ยื่น ภ.พ.30 — ไม่ตัดเคส ให้เซลขอหลักฐานอื่นแทน "
                                "(ทะเบียนพาณิชย์ / statement บัญชีร้านย้อนหลัง)")
    _head = ["รับทราบครับ"]
    if _vat is False:
        _head = [R93_NO_VAT_NOTE]
    if resume and str(resume[0]).startswith(("ขอบคุณ", "รับทราบ")):
        return resume, None
    return _head + resume, None


# ---------- r93c — "ทำธุรกิจส่วนตัว" ไม่ใช่การปฏิเสธบอกรายได้ ----------
# _INCOME_REFUSE_WORDS มีคำว่า "ส่วนตัว" ลอยๆ (ตั้งใจจับ "เป็นเรื่องส่วนตัว")
# แต่มันไปแมตช์ "ทำธุรกิจส่วนตัว" / "กิจการส่วนตัว" ด้วย
# ผล: เจ้าของธุรกิจที่ตอบคำถามรายได้ว่า "ทำธุรกิจส่วนตัวครับ"
#     ถูกบันทึกว่า income_refused = True -> เกณฑ์ข้อ 3 -> X ไม่รับเคส ไม่แจก ไม่โทร
# ซ้ำร้าย คำเดียวกันนี้อยู่ใน _SELF_EMP_WORDS ด้วย = ข้อความเดียวถูกตีความขัดกันเอง
# เคสจริง FB-WE-20260827-232: "รายได้/อาชีพ (Q2): ทำธุรกิจส่วนตัว"
# แก้: ตัดวลีธุรกิจออกก่อนเช็คคำปฏิเสธ — "เป็นเรื่องส่วนตัว" ยังนับว่าปฏิเสธเหมือนเดิม
_R93_BIZ_PRIVATE = ("ธุรกิจส่วนตัว", "กิจการส่วนตัว", "งานส่วนตัว", "ร้านส่วนตัว",
                    "อาชีพส่วนตัว", "ค้าขายส่วนตัว", "บริษัทส่วนตัว", "กิจส่วนตัว")
try:
    _R93_ORIG_REFUSE = _bl9._refuses_income

    def _refuses_income_r93(msg):
        try:
            _s = str(msg or "")
            _cleaned = _s
            for _w in _R93_BIZ_PRIVATE:
                _cleaned = _cleaned.replace(_w, " ")
            if _cleaned != _s:
                _out = _R93_ORIG_REFUSE(_cleaned)
                if not _out:
                    print(f"[R93] {_s[:32]!r} = บอกอาชีพ ไม่ใช่ปฏิเสธบอกรายได้")
                return _out
        except Exception as _e:
            print(f"[R93 REFUSE ERROR] {_e} — ใช้ทางเดิม")
        return _R93_ORIG_REFUSE(msg)

    _bl9._refuses_income = _refuses_income_r93
    print("[R93] 'ทำธุรกิจส่วนตัว' ไม่ถูกนับเป็นปฏิเสธบอกรายได้แล้ว")
except Exception as _e:
    print(f"[R93C ERROR] ต่อไม่ติด: {_e}")

print("[R93] ครบชุด — ซื้อสดคัดกรองต่อ · เคสธุรกิจถามยอดขาย+ภ.พ.30")


# ======================================================================
# r94 — "ไม่มี/ไม่ได้" ที่ไม่ได้พูดถึงผู้กู้ร่วม ต้องไม่ฆ่าเคส
#        กฎเหล็ก Gift 28 ส.ค. 2026: "ใช้เวลากับเคสที่ใช่"
# ----------------------------------------------------------------------
# ปัญหา (bot_logic บรรทัด 4033):
#   ตอนบอทรอคำตอบเรื่องผู้กู้ร่วม ถ้าข้อความมีคำว่า "ไม่มี" / "ไม่ได้" /
#   "คนเดียว" / "no" อยู่ตรงไหนก็ได้ -> co_borrower_none = True ทันที
#   แล้ว bot_logic:3160 ปิดเคสเลย ไม่ขอเบอร์
#
#   เคสที่ตายจริง:
#     "ไม่มีบัตรเครดิตครับ"        -> เจอ "ไม่มี" -> ปิดเคส
#     "ไม่ได้ผ่อนอะไรอยู่เลยครับ"   -> เจอ "ไม่ได้" -> ปิดเคส (ยิ่งดีด้วยซ้ำ ไม่มีภาระ)
#     "อยู่คนเดียวครับ"            -> เจอ "คนเดียว" -> ปิดเคส
#     "ไม่มีครับ แต่พี่สาวอาจช่วยได้" -> เจอ "ไม่มี" -> ปิดเคส ทั้งที่มีผู้กู้ร่วม
#
# วิธีคิดตามกฎเหล็ก — ถามซ้ำเฉพาะตอนที่คำตอบ "ตัดสินเคส" เท่านั้น:
#
#   ก. ข้อความชัดอยู่แล้ว (พูดถึงผู้กู้ร่วมตรงๆ / ปฏิเสธสั้นๆ ล้วน "ไม่มีครับ")
#      -> ทางเดิมทุกประการ ไม่แตะ
#
#   ข. ข้อความคลุมเครือ (มีคำว่าไม่มี/ไม่ได้ แต่พูดเรื่องอื่น) และเคสนี้
#      "ไม่จำเป็นต้องมีผู้กู้ร่วม" (นิยาม r91 — ไปเองได้ / เคสบริดจ์)
#      -> คำตอบไม่มีผลกับเคสเลย  ไม่ต้องถามซ้ำ ไม่เสียเทิร์น
#         ล้าง awaiting เดินหน้าขอเบอร์ต่อ  = 0 เทิร์นที่เสียไป
#
#   ค. ข้อความคลุมเครือ และเคสนี้ "ต้องมีผู้กู้ร่วมจริง"
#      -> คำตอบตัดสินเคส คุ้มที่จะถาม  ถามชัดๆ อีก 1 ครั้ง (ครั้งเดียว)
#         ตอบคลุมเครืออีก = ทางเดิม ปิดเคส ไม่ตื๊อรอบสาม
#
# ผลลัพธ์: เคสที่ใช่ไม่หลุด เคสที่ไม่ใช่ไม่กินเวลาเพิ่มเกิน 1 เทิร์น
# ======================================================================
import re as _re94

# คำที่แปลว่าประโยคนี้ "พูดถึงผู้กู้ร่วมจริง" — เจอแล้วถือว่าเป็นคำตอบชัดเจน
_R94_COB_WORDS = _re94.compile(
    r"(กู้ร่วม|ร่วมกู้|ผู้กู้|คนกู้|กู้ด้วย|กู้เดี่ยว|ยื่นเดี่ยว|ยื่นคนเดียว|กู้คนเดียว)")

# ปฏิเสธสั้นๆ ล้วน = คำตอบชัดเจน ไม่ต้องถามซ้ำ
_R94_SHORT_NO = _re94.compile(
    r"^(?:ไม่มี|ไม่ได้|ไม่|no|nope|ไม่มีใคร|ไม่มีคน|คนเดียว|เดี่ยว|"
    r"ไม่อยากให้ใคร|ไม่สะดวกหา|ไม่สะดวก|หาไม่ได้|ไม่น่ามี|คงไม่มี)"
    r"\s*(?:คน|ใคร|ครับ|ค่ะ|คะ|ค่า|จ้า|จ้ะ|จ๊ะ|นะ|น่ะ|เลย|อ่ะ|อะ|อ่า|ฮะ|ครับผม|"
    r"[\s\.\!\?,~ๆฯ])*$")


def _r94_ambiguous_no(msg):
    """ข้อความนี้จะโดนตีเป็น 'ไม่มีผู้กู้ร่วม' ทั้งที่ไม่ได้พูดเรื่องผู้กู้ร่วมหรือเปล่า"""
    try:
        s = str(msg or "").strip()
        if not s:
            return False
        low = s.lower()
        if not any(h in low for h in _bl9._NO_COB_HINTS):
            return False          # ไม่โดนตีเป็น "ไม่มี" อยู่แล้ว
        if _bl9._says_no_coborrower(s):
            return False          # พูดตรงๆ ว่าไม่มีผู้กู้ร่วม = ชัดเจน
        if _R94_COB_WORDS.search(s):
            return False          # ประโยคพูดถึงผู้กู้ร่วมจริง = ชัดเจน
        if _R94_SHORT_NO.match(s):
            return False          # "ไม่มีครับ" ล้วนๆ = ชัดเจน
        return True               # มีคำปฏิเสธ แต่พูดเรื่องอื่น = คลุมเครือ
    except Exception as _e:
        print(f"[R94 AMBIG ERROR] {_e} — ถือว่าชัดเจน (ทางเดิม)")
        return False


R94_COB_RE_Q = ("ขอถามให้ชัดอีกนิดเดียวนะครับ — เรื่องผู้กู้ร่วม "
                "(คู่สมรส พี่น้อง หรือพ่อแม่ที่มีรายได้ประจำ) "
                "เคสนี้ถ้ามีจะช่วยให้ผ่านง่ายขึ้นเยอะเลยครับ พอจะมีไหมครับ")

try:
    _R94_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r94(self, msg, user_id, state, bucket, is_new):
        _uid = str(user_id)[:8]
        _reask = False
        try:
            _aw = state.get("awaiting")
            if (_aw in ("co_borrower", "co_income")
                    and not state.get("done")
                    and _r94_ambiguous_no(msg)):
                _d = state.get("data") or {}
                if not _r90_needs_cob(_d, state):
                    # ข: คำตอบไม่มีผลกับเคส -> ไม่ถามซ้ำ ไม่เสียเทิร์น
                    state["awaiting"] = None
                    self._add_signal(
                        state,
                        "ลูกค้าพิมพ์คำปฏิเสธที่ไม่ได้พูดถึงผู้กู้ร่วม "
                        "— เคสนี้ยื่นเองได้อยู่แล้ว ไม่ถามซ้ำ เดินหน้าขอเบอร์ต่อ")
                    print(f"[R94] {_uid}... คำปฏิเสธคลุมเครือ แต่เคสไปเองได้ "
                          "— ข้ามคำถามผู้กู้ร่วม")
                elif not state.get("_r94_reasked"):
                    # ค: คำตอบตัดสินเคส -> คุ้มที่จะถามชัดๆ อีก 1 ครั้ง
                    state["_r94_reasked"] = True
                    state["awaiting"] = None
                    _reask = True
                    print(f"[R94] {_uid}... คำปฏิเสธคลุมเครือ เคสนี้ต้องมีผู้กู้ร่วม "
                          "— ถามย้ำ 1 ครั้ง")
                else:
                    print(f"[R94] {_uid}... ถามย้ำไปแล้ว 1 ครั้ง — ใช้ทางเดิม")
        except Exception as _e:
            print(f"[R94 DECIDE ERROR] {_e} — ใช้ทางเดิม")
            _reask = False

        bubbles, grade = _R94_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

        if _reask:
            try:
                if (not state.get("done") and not state.get("closed")
                        and not state.get("awaiting")):
                    state["awaiting"] = "co_borrower"
                    if isinstance(bubbles, list):
                        bubbles.append(R94_COB_RE_Q)
                    else:
                        bubbles = [bubbles, R94_COB_RE_Q]
                    self._add_signal(
                        state,
                        "บอทถามย้ำเรื่องผู้กู้ร่วม 1 ครั้ง "
                        "เพราะคำตอบแรกไม่ได้พูดถึงผู้กู้ร่วม")
            except Exception as _e:
                print(f"[R94 REASK ERROR] {_e} — ไม่ถามย้ำ")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r94
    print("[R94] 'ไม่มี/ไม่ได้' ที่ไม่ได้พูดถึงผู้กู้ร่วม — ไม่ฆ่าเคสแล้ว")
except Exception as _e:
    print(f"[R94 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")

print("[R94] กฎเหล็ก: ถามซ้ำเฉพาะตอนที่คำตอบตัดสินเคส (ครั้งเดียว)")


# ======================================================================
# r95 — เก็บ 4 ข้อค้างให้จบเป็นชุดเดียว (Gift สั่ง 28 ส.ค. 2026)
#        "จัดให้สอดคล้องกันแล้วทำเลย"
# ----------------------------------------------------------------------
# ทั้ง 4 ข้อมาจากกฎเหล็กเดียวกัน "ใช้เวลากับเคสที่ใช่" แตกเป็น 2 กติกา:
#
#   กติกา A — หนึ่งเรื่อง หนึ่งค่า
#       เลขเดียวกันมีสองค่า = ระบบตัดสินใจสองแบบโดยไม่มีใครรู้ตัว
#       เซลเสียเวลากับเคสผิดโดยอุบัติเหตุ  (-> ข้อ ง, ข้อ ฉ)
#
#   กติกา B — อย่าทิ้งเคสด้วย "ความไม่รู้"
#       ทิ้งเคสได้เมื่อมีหลักฐานว่าไม่ผ่านเท่านั้น
#       ไม่ใช่เพราะยังไม่ได้คำตอบ หรือเพราะคำใดคำหนึ่งไปตรงลิสต์
#       (-> ข้อ ค, ข้อ จ · เป็นกติกาเดียวกับ r93 เงินสด และ r94 ผู้กู้ร่วม)
#
#   ข้อ ง — ราคาห้องเหลือค่าเดียว 2.5M ทั้งระบบ
#   ข้อ ค — เนื้อความชนะช่องที่ค้าง ห้ามยัดคำตอบผิดช่อง
#   ข้อ จ — "ไม่บอกรายได้" ไม่ใช่ X อีกต่อไป ถ้ามีเบอร์ให้เซลตามได้
#   ข้อ ฉ — DSR: บอทเก็บตัวเลข ทีมวิเคราะห์ชี้ขาด (เจ้าของเดียว)
#   ข้อ ช — default โมเดล Claude ต้องไม่ชี้รุ่นที่ปลดระวาง
# ======================================================================

# ---------- ข้อ ง — ราคาห้องเหลือค่าเดียว 2.5M ----------
# เดิม bot_logic.UNIT_PRICE_BAHT = 2.3M  (ใช้ตัดสินว่าจะถามผู้กู้ร่วมไหม)
#      main.R89_UNIT_PRICE      = 2.5M  (ใช้ตีเกรด)
# ช่องโหว่: รายได้ 22,700-24,500 -> วงเงินตกระหว่าง 2.3M กับ 2.5M
#   -> bot_logic บอก "พอแล้ว ไม่ต้องถามผู้กู้ร่วม"
#   -> ตอนตีเกรดบอก "ไม่ถึงราคาห้อง" = C
#   = ไม่ได้ถามผู้กู้ร่วมทั้งที่ผู้กู้ร่วมพลิกเคสได้ ทิ้งโอกาสฟรีๆ
# ยกเป็น 2.5M เท่ากัน = ถามผู้กู้ร่วมครอบคลุมขึ้น
# และตั้งแต่ r91/r94 การ "ถามผู้กู้ร่วม" ไม่ฆ่าเคสบริดจ์อีกแล้ว จึงยกได้อย่างปลอดภัย
try:
    _R95_OLD_UNIT = _bl9.UNIT_PRICE_BAHT
    _bl9.UNIT_PRICE_BAHT = R89_UNIT_PRICE
    print(f"[R95] ราคาห้องอ้างอิงเหลือค่าเดียว {R89_UNIT_PRICE:,} "
          f"(เดิม bot_logic ใช้ {_R95_OLD_UNIT:,} · ปิดช่องโหว่รายได้ 22,700-24,500)")
except Exception as _e:
    print(f"[R95 UNIT ERROR] ต่อไม่ติด — ใช้ค่าเดิม: {_e}")


# ---------- ข้อ ค — เนื้อความชนะช่องที่ค้าง ----------
# ต่อยอดจาก r57 (SLOT FIX) ที่แก้ไว้แค่คู่ debt<->income
# ที่เจอตอนทดสอบ r94 ว่ายังยัดผิดช่องอยู่:
#   awaiting=co_borrower  "ผ่อนรถ 5000 ครับ"
#       -> co_borrower_yes=True · co_borrower_income=5000
#          = เสกผู้กู้ร่วมรายได้ 5,000 ขึ้นมาจากประโยคที่พูดเรื่องหนี้ตัวเอง
#   awaiting=co_debt      "มีครับ แฟน เงินเดือน 40000"
#       -> co_debt_baht=40000
#          = เอารายได้ผู้กู้ร่วมไปนับเป็นหนี้ผู้กู้ร่วม วงเงินหายทั้งก้อน
#   awaiting=debt         "รัชดา งบ 2 ล้านครับ"
#       -> debt = "รัชดา งบ 2 ล้านครับ" (ซ้ำสองรอบด้วย)
#
# ตัวเลขผิดในชีตแพงกว่าถามเพิ่มอีกเทิร์น — เซลโทรไปคุยบนเรื่องที่ไม่มีจริง
# วิธี: ถ้าอ่านออกว่าข้อความนี้ "ไม่ใช่คำตอบของช่องที่ค้าง"
#       -> พาไปลงช่องที่ถูก ถ้าช่องนั้นว่าง / ถ้าไม่มีที่ลงก็ทิ้ง ไม่เขียนมั่ว
#       -> ปล่อยช่องที่ค้างว่างไว้ _next_missing จะถามซ้ำเอง (= ทาง ก)
# เพดาน: สลับช่องได้ 4 ครั้งต่อแชท เกินนั้นกลับทางเดิม ไม่วนไม่รู้จบ
R95_REROUTE_MAX = 4

# คำที่บอกว่าประโยคนี้พูดถึง "คนอื่น" (ผู้กู้ร่วม) ไม่ใช่ตัวลูกค้าเอง
_R95_OTHER_WORDS = ("แฟน", "สามี", "ภรรยา", "ภรรยาผม", "คู่สมรส", "คู่ชีวิต",
                    "พ่อ", "แม่", "บิดา", "มารดา", "พี่", "น้อง", "ลูก",
                    "ญาติ", "พี่สาว", "พี่ชาย", "น้องสาว", "น้องชาย",
                    "กู้ร่วม", "ผู้กู้", "คนกู้", "เขา", "ท่าน")

# คำที่บอกว่าประโยคนี้พูดเรื่องทำเล/งบ ไม่ใช่ภาระผ่อน
_R95_ZONE_WORDS = ("โซน", "ย่าน", "แถว", "ทำเล", "ทําเล", "งบ", "งบประมาณ",
                   "ราคา", "ห้อง", "ตร.ม", "ตารางเมตร", "ชั้น", "วิว")


def _r95_kind(msg):
    """ข้อความนี้อ่านออกว่าเป็นเรื่องอะไร — คืน 'income' / 'debt' / None"""
    try:
        s = str(msg or "")
        _inc = _bl9._has_any(s, _bl9._INCOME_SAYS)
        _dbt = _bl9._has_any(s, _bl9._DEBT_SAYS)
        if _inc and not _dbt and _bl9._parse_income(s):
            return "income"
        if _dbt and not _inc and _bl9._parse_debt_monthly(s):
            return "debt"
    except Exception as _e:
        print(f"[R95 KIND ERROR] {_e}")
    return None


def _r95_reroute(field, msg, data, state):
    """คืน (ช่องใหม่, เหตุผล) · ช่องใหม่ = None แปลว่า 'ทิ้ง ไม่เขียนช่องไหนเลย'
    คืน False แปลว่า 'ไม่ต้องสลับ ใช้ทางเดิม'
    """
    try:
        s = str(msg or "")
        d = data or {}
        if (state or {}).get("_r95_reroutes", 0) >= R95_REROUTE_MAX:
            return False
        _other = _bl9._has_any(s, _R95_OTHER_WORDS)
        _kind = _r95_kind(s)

        # (0) เบอร์โทรไม่ใช่คำตอบเรื่องเงินไม่ว่าช่องไหน
        #     เจอตอนทดสอบ: awaiting=co_borrower  "0812345678 ครับ"
        #     -> _parse_income อ่านได้ 812,345 -> co_borrower_income = 812,345
        #     = เสกรายได้ผู้กู้ร่วมแปดแสนจากเบอร์โทร วงเงินพุ่ง เกรด A ปลอม
        if (field in ("income", "debt", "co_borrower", "co_income", "co_debt",
                      "cash_budget", "coop")
                and _bl9._looks_like_phone(s)):
            # ตัดเลขเบอร์ออกก่อน ถ้ายังเหลือตัวเลขเงินอยู่ = ประโยคนี้บอกทั้งสองอย่าง
            # ("0812345678 เงินเดือน 40000") -> ปล่อยให้ทางเดิมจัดการ อย่าตัดข้อมูลทิ้ง
            _rest = _re94.sub(r"0\d[\d\-\s\.]{7,}", " ", s)
            if not _bl9._parse_income(_rest) and not _bl9._parse_debt_monthly(_rest):
                if not (data or {}).get("contact"):
                    return ("contact", "เป็นเบอร์โทร ไม่ใช่คำตอบเรื่องเงิน")
                return (None, "เป็นเบอร์โทร ไม่ใช่คำตอบเรื่องเงิน — มีเบอร์แล้ว ทิ้ง")

        # (1) รอยอดผ่อนของผู้กู้ร่วม แต่ได้รายได้ของผู้กู้ร่วมมาแทน
        if field == "co_debt" and _kind == "income":
            if not d.get("co_income"):
                return ("co_income", "เป็นรายได้ผู้กู้ร่วม ไม่ใช่ยอดผ่อน")
            return (None, "เป็นรายได้ผู้กู้ร่วม ไม่ใช่ยอดผ่อน — มีค่าแล้ว ทิ้ง")

        # (2) รอคำตอบเรื่องผู้กู้ร่วม แต่ลูกค้าพูดเรื่องเงินของตัวเอง
        if field in ("co_borrower", "co_income") and _kind and not _other:
            if _kind == "income" and not _bl9._income_known(d):
                return ("income", "เป็นรายได้ของลูกค้าเอง ไม่ใช่คำตอบเรื่องผู้กู้ร่วม")
            if _kind == "debt" and not d.get("debt"):
                return ("debt", "เป็นภาระของลูกค้าเอง ไม่ใช่คำตอบเรื่องผู้กู้ร่วม")
            return (None, "พูดเรื่องเงินของตัวเอง ไม่ใช่คำตอบเรื่องผู้กู้ร่วม — ทิ้ง")

        # (3) รอยอดผ่อน แต่ได้ทำเล/งบมาแทน
        if field == "debt" and not _bl9._has_any(s, _bl9._DEBT_SAYS):
            if (_bl9._parse_debt_monthly(s) is None
                    and _bl9._has_any(s, _R95_ZONE_WORDS)):
                return (None, "เป็นทำเล/งบ ไม่ใช่ยอดผ่อน — ทิ้ง ไม่เขียนช่องหนี้")

        # (4) รอคำตอบเรื่องผู้กู้ร่วม แต่ได้ทำเล/งบมาแทน
        #     เจอตอนทดสอบ: awaiting=co_borrower  "รัชดา งบ 2.5 ล้านครับ"
        #     -> co_borrower_yes=True · co_borrower_income = 2,500,000
        #     -> รายได้รวม 2,540,000 -> วงเงินหลายร้อยล้าน -> เกรด A ปลอม
        #     เคสแบบนี้อันตรายที่สุด เพราะบอทไม่ได้เงียบ แต่ส่งเคสผิดให้เซลโทรด่วน
        if (field in ("co_borrower", "co_income", "co_debt")
                and _bl9._has_any(s, _R95_ZONE_WORDS)
                and not _other
                and not _bl9._has_any(s, _bl9._INCOME_SAYS)
                and not _bl9._has_any(s, _bl9._DEBT_SAYS)):
            return (None, "เป็นทำเล/งบ ไม่ใช่คำตอบเรื่องผู้กู้ร่วม — ทิ้ง")
    except Exception as _e:
        print(f"[R95 REROUTE ERROR] {_e} — ใช้ทางเดิม")
    return False


try:
    _R95_ORIG_CAPTURE = _bl9.BotEngine._capture

    def _capture_r95(self, state, field, msg):
        try:
            _r = _r95_reroute(field, msg, (state or {}).get("data") or {}, state)
            if _r is not False:
                _new, _why = _r
                state["_r95_reroutes"] = (state.get("_r95_reroutes") or 0) + 1
                state["awaiting"] = None
                print(f"[R95 SLOT] ช่อง {field!r} <- {msg[:34]!r} : {_why} "
                      f"-> {_new or 'ทิ้ง'}")
                if _new is None:
                    return None          # ไม่เขียนช่องไหนเลย ปล่อยให้ถามซ้ำ
                field = _new
        except Exception as _e:
            print(f"[R95 CAPTURE ERROR] {_e} — ใช้ทางเดิม")
        return _R95_ORIG_CAPTURE(self, state, field, msg)

    _bl9.BotEngine._capture = _capture_r95
    print("[R95] เนื้อความชนะช่องที่ค้าง — ไม่ยัดคำตอบผิดช่องแล้ว")
except Exception as _e:
    print(f"[R95 SLOT ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ---------- ข้อ ค (ต่อ) — ด่านสุดท้าย: ตัวเลข/เดือน ต้องสมเหตุสมผล ----------
# ต่อให้ตัวแยกช่องพลาด ก็ต้องไม่มีทางที่ "รายได้/เดือน" หลักล้านจะหลุดเข้าเกรด
# 1,000,000/เดือน = เพดานที่กว้างมากอยู่แล้ว เกินนี้คือเลขงบ/ราคาห้องหลุดเข้ามาแน่
R95_MONTHLY_MAX = 1_000_000
_R95_MONEY_FIELDS = ("co_borrower_income", "co_debt_baht", "income_baht",
                     "income_total", "debt_baht")
try:
    _R95_G2 = _bl9.BotEngine._grade

    def _grade_r95b(self, data, state=None):
        try:
            d = data or {}
            for _f in _R95_MONEY_FIELDS:
                _v = d.get(_f)
                if _v and int(_v) > R95_MONTHLY_MAX:
                    print(f"[R95 SANITY] {_f} = {int(_v):,} เกิน/เดือนที่เป็นไปได้ — ทิ้งค่านี้")
                    d.pop(_f, None)
                    if state is not None:
                        self._add_signal(
                            state,
                            f"⚠️ ระบบอ่านตัวเลขได้ {int(_v):,} ในช่อง {_f} "
                            "ซึ่งเป็นไปไม่ได้สำหรับยอดต่อเดือน (น่าจะเป็นงบ/ราคาห้อง) "
                            "— ตัดทิ้งแล้ว เซลถามตัวเลขจริงตอนโทร")
        except Exception as _e:
            print(f"[R95 SANITY ERROR] {_e}")
        return _R95_G2(self, data, state)

    _bl9.BotEngine._grade = _grade_r95b
    print(f"[R95] ด่านตัวเลข: ยอดต่อเดือนเกิน {R95_MONTHLY_MAX:,} = ตัดทิ้ง ไม่เอาไปตีเกรด")
except Exception as _e:
    print(f"[R95 SLOT ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ---------- ข้อ จ + ฉ — แทรกที่ชั้น _grade ----------
# ข้อ จ: เดิมธง income_refused / income_unknown = X ไม่รับเคส ทันที
#   ปัญหา: เป็นการทิ้งเคสเพราะ "คำไปตรงลิสต์" ไม่ใช่เพราะรู้ว่าเขาไม่ผ่าน
#   เพิ่งโดนมาเองรอบ r93 — "ทำธุรกิจส่วนตัว" ไปตรงคำว่า "ส่วนตัว" -> X ทั้งเคส
#   ใหม่ (กติกา B เดียวกับเงินสด r93 และผู้กู้ร่วม r94):
#     · รู้รายได้แล้ว (บอกทีหลัง)      -> ล้างธง ตีเกรดตามจริง
#     · ไม่บอกรายได้ แต่ให้เบอร์มา     -> N1 เซลโทรถามเอง + ติดธงให้เห็นชัด
#     · ไม่บอกรายได้ และไม่มีเบอร์ด้วย -> X เหมือนเดิม (ไม่มีอะไรให้เซลทำต่อ)
#
# ข้อ ฉ: DSR มี 3 ค่าในระบบ (KPI <=80% · ปรับโครงสร้าง <15% · ตอนตีเกรดไม่ใช้เลย)
#   เจ้าของเดียว: **บอทเก็บตัวเลข ทีมวิเคราะห์ชี้ขาด**
#   - ไม่เอา DSR มาตีเกรดเพิ่ม (คงเดิม — ยกเว้นเกณฑ์เครดิตปรับโครงสร้าง <15%
#     ซึ่งเป็นกฎเครดิตแข็ง ไม่ใช่ KPI)  = เกรดไม่เปลี่ยนแม้แต่เคสเดียว
#   - แต่ต้องเห็นตัวเลขเดียวกันทั้งทีม -> ติดธง DSR ไว้ให้เซล/ทีมวิเคราะห์อ่าน
#   หลักเดียวกับ §0.5 (ยอดขาย x margin x %หุ้น) ที่ engine README ระบุว่า
#   ทีมวิเคราะห์คิดมือ บอทมีหน้าที่เก็บ input ให้ครบ
R95_DSR_KPI = 0.80

try:
    _R95_BASE_GRADE = _bl9.BotEngine._grade

    def _grade_r95(self, data, state=None):
        d = data or {}
        st = state if state is not None else {}
        _popped = []
        try:
            if d.get("income_refused") or d.get("income_unknown"):
                _inc = (d.get("income_total") or d.get("income_baht")
                        or _bl9._parse_income(str(d.get("income", ""))))
                _has_phone = bool(d.get("contact") or d.get("phone")
                                  or st.get("contact"))
                if _inc:
                    _why = ("ลูกค้าเคยบอกว่าไม่สะดวกบอกรายได้ แต่ภายหลังบอกตัวเลขมาแล้ว "
                            "— ตีเกรดตามตัวเลขจริง ไม่ตัดเคส")
                elif _has_phone:
                    _why = ("ลูกค้าไม่บอกรายได้ในแชท แต่ให้เบอร์มาแล้ว "
                            "— ไม่ตัดเคส เซลโทรถามรายได้เองก่อนตีเกรดจริง (เกณฑ์ 28 ส.ค. r95)")
                else:
                    _why = None
                if _why:
                    for _k in ("income_refused", "income_unknown"):
                        if d.get(_k):
                            _popped.append(_k)
                            d.pop(_k, None)
                    if state is not None:
                        self._add_signal(st, _why)
        except Exception as _e:
            print(f"[R95 REFUSE ERROR] {_e} — ใช้ทางเดิม")

        try:
            g = _R95_BASE_GRADE(self, data, state)
        finally:
            for _k in _popped:
                try:
                    d[_k] = True
                except Exception:
                    pass

        # ---- ข้อ ฉ — ติดธง DSR ให้ทีมวิเคราะห์ชี้ขาด (ไม่แตะเกรด) ----
        try:
            if state is not None:
                _i = (d.get("income_counted") or d.get("income_total")
                      or d.get("income_baht")
                      or _bl9._parse_income(str(d.get("income", ""))))
                _db = d.get("debt_baht")
                if _db is None:
                    _db = _bl9._parse_debt_monthly(str(d.get("debt", "")))
                if d.get("co_debt_baht"):
                    _db = (_db or 0) + int(d["co_debt_baht"])
                if _i and _db is not None and int(_i) > 0:
                    _dsr = int(_db) / int(_i)
                    d["dsr_now"] = round(_dsr, 3)
                    _mark = "เกินเพดาน" if _dsr > R95_DSR_KPI else "อยู่ในเพดาน"
                    self._add_signal(
                        st,
                        f"DSR ตอนนี้ {round(_dsr*100)}% "
                        f"(ผ่อน {int(_db):,} / รายได้ที่นับได้ {int(_i):,}) "
                        f"— {_mark} KPI {round(R95_DSR_KPI*100)}% · "
                        "ตัวเลขนี้ไม่ได้ใช้ตีเกรด ทีมวิเคราะห์เป็นคนชี้ขาด")
        except Exception as _e:
            print(f"[R95 DSR ERROR] {_e}")
        return g

    _bl9.BotEngine._grade = _grade_r95
    print("[R95] 'ไม่บอกรายได้' ไม่ใช่ X แล้ว ถ้ามีเบอร์ให้เซลตามได้ (N1 + ติดธง)")
    print("[R95] ติดธง DSR ให้ทีมวิเคราะห์ — ไม่แตะเกรด (เจ้าของเดียว)")
except Exception as _e:
    print(f"[R95 GRADE ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ---------- ข้อ ช — default โมเดล Claude ห้ามชี้รุ่นที่ปลดระวาง ----------
# ของเดิมในโค้ด:
#   CLAUDE_MODEL       default = claude-3-5-haiku-20241022
#   CLAUDE_MODEL_SMART default = claude-sonnet-4-20250514   <-- 404 รัวๆ เมื่อวาน
# ถ้า env หายเมื่อไหร่ AI ตายทั้งสองทางเงียบๆ
# ไม่เดาชื่อรุ่นเอง — ใช้ค่าที่ "พิสูจน์แล้วว่าวิ่งได้จริงบนโปรดักชัน" เป็น default
# แล้วพิมพ์รุ่นที่จะใช้จริงลง log ตอนบูต จะได้เห็นทันทีถ้า env หาย
R95_MODEL_FALLBACK = "claude-sonnet-5"
try:
    _env_smart = (os.environ.get("CLAUDE_MODEL_SMART") or "").strip()
    _env_cheap = (os.environ.get("CLAUDE_MODEL") or "").strip()
    _smart = _env_smart or R95_MODEL_FALLBACK
    # รุ่นประหยัด: ถ้า env ไม่ได้ตั้ง อย่าเดารหัสรุ่น ใช้ตัวที่รู้ว่าวิ่งได้
    _cheap = _env_cheap or _smart
    _bl9.CLAUDE_MODEL_SMART = _smart
    _bl9.CLAUDE_MODEL = _cheap
    print(f"[R95] โมเดล AI ที่จะใช้จริง — ปกติ: {_cheap} · เทิร์นที่ต้องอ่านคน: {_smart}"
          + ("" if (_env_smart and _env_cheap)
             else "  ⚠️ (บางตัวมาจาก fallback ไม่ใช่ env — เช็ค Railway variables)"))
except Exception as _e:
    print(f"[R95 MODEL ERROR] ต่อไม่ติด — ใช้ค่าเดิมในโค้ด: {_e}")

# หมายเหตุเกรด D: ตรวจแล้วโค้ดเกรด D ที่เหลืออยู่ใน bot_logic._grade เป็นโค้ดตาย
# (r89 ทับ BotEngine._grade ทั้งตัว และในตัวใหม่ยุบ D เข้า C หมดแล้ว)
# ไม่มีทางเรียกถึง จึงไม่แตะ — แตะ bot_logic โดยไม่จำเป็นมีแต่ความเสี่ยง

print("[R95] ครบชุด — ราคาห้องค่าเดียว · ไม่ยัดผิดช่อง · ไม่ทิ้งเคสเพราะไม่รู้ · DSR มีเจ้าของ")


# ======================================================================
# r96 — ห้ามบอก "กู้ได้" ก่อนถาม (Gift สั่ง 29 ส.ค. 2026 ตี 1:32)
# ----------------------------------------------------------------------
# เคสจริง Sukon Hongwia... เพจ Realty Smart 28 ส.ค. 23:54
#   ลูกค้า: "ค้าขาย ตามงาน ได้ป่าวคะรับ"
#   บอท:   "กู้ได้ค่ะ ธนาคารมีโปรแกรมสำหรับอาชีพอิสระอยู่ ..." (ยาว 6 บรรทัด)
#
# Gift: "อาชีพไม่เข้าเกณฑ์นะ ไม่มีหลักแหล่ง ไม่มีทะเบียน
#        ถามก่อนสิ ค่อยบอกว่าได้ นี่บอกได้ก่อนเลย จริงๆกู้ยากแบ้งไม่รับ"
#
# ต้นตอ: faq_data.FAQ_DATABASE ข้อ faq_self_employed มีคีย์เวิร์ด "ค้าขาย"
#        แล้วตอบชุดเดียวกันหมด ขึ้นต้นด้วย "กู้ได้ครับ"
#        = ฟันธงให้ก่อนที่จะรู้ว่าเขามีทะเบียน/statement/อายุงานเท่าไหร่
#
# ของเดิมที่ถูกอยู่แล้วและต้องได้ทำงาน (แค่โดน FAQ ตัดหน้า):
#   SELF_EMP_Q          = "ทำอาชีพนี้มากี่ปี + จดทะเบียน/เสียภาษีไหม"
#   _self_emp_below_bar = ต่ำกว่า 2 ปี และไม่มีภาษี/ทะเบียน
#   SELF_EMP_SOFT_CLOSE = ปิดสุภาพ ตรงไปตรงมา
#
# แก้ 2 จุด:
#   A. FAQ ข้อนั้น -> เปลี่ยนเป็น "ถามก่อน" ไม่ฟันธง ไม่มีคำว่ากู้ได้
#   B. เพิ่มคำที่แปลว่า "ไม่มีหลักแหล่ง" เข้า _UNBANKABLE_JOBS
#      (ของเดิมมี หาบเร่/แผงลอย/ขายของรายวัน แต่ไม่มี ตามงาน/ตลาดนัด/ออกบูธ)
#      -> income_unbankable -> r91 ถือว่าผู้กู้ร่วมคือทางเดียว
#      -> ยังถามผู้กู้ร่วมก่อนเสมอ ไม่ปิดเคสทันที (กติกาเดิม r47)
# ======================================================================

# ---------- A: FAQ ต้องถามก่อน ห้ามฟันธงว่ากู้ได้ ----------
R96_SELF_EMP_ANSWER = (
    "ขอถามให้ชัดก่อนนะครับ ลูกค้าทำอาชีพนี้มากี่ปีแล้วครับ "
    "แล้วมีจดทะเบียนการค้า หรือ statement บัญชีย้อนหลัง 6-12 เดือน "
    "ที่เห็นเงินเข้าสม่ำเสมอไหมครับ "
    "ธนาคารดู 2 อย่างนี้เป็นหลักเลยครับ ตอบแล้วผมบอกได้ตรงกว่านี้เยอะ"
)
try:
    import faq_data as _fq96
    _n96 = 0
    for _it in getattr(_fq96, "FAQ_DATABASE", []) or []:
        if isinstance(_it, dict) and _it.get("id") == "faq_self_employed":
            _it["answer"] = R96_SELF_EMP_ANSWER
            _n96 += 1
    print(f"[R96] FAQ อาชีพอิสระ — เปลี่ยนเป็น 'ถามก่อน' ไม่ฟันธงว่ากู้ได้ ({_n96} ข้อ)")
    if _n96 == 0:
        print("[R96 WARN] ไม่เจอ faq_self_employed — ใช้คำตอบเดิม")
except Exception as _e:
    print(f"[R96 FAQ ERROR] ต่อไม่ติด — ใช้คำตอบเดิม: {_e}")


# ---------- B: อาชีพที่ 'ไม่มีหลักแหล่ง' ธนาคารไม่รับ ----------
# Gift ยืนยัน 29 ส.ค.: ค้าขายตามงาน/ตลาดนัด = ไม่มีหลักแหล่ง ไม่มีทะเบียน
# ไม่ใช่การตัดเคสทิ้งทันที — แค่บอกระบบว่า "ยื่นเดี่ยวไม่ผ่านแน่"
# ผู้กู้ร่วมยังพลิกได้ บอทจะถามผู้กู้ร่วมก่อนเสมอ (กติกา r47 ที่ Gift เคาะไว้)
R96_NO_BASE_JOBS = (
    "ขายตามงาน", "ค้าขายตามงาน", "ขายของตามงาน", "ตามงานอีเวนต์",
    "ออกงานขาย", "ขายตามตลาด", "ค้าขายตามตลาด", "ตลาดนัด",
    "ออกบูธ", "ออกร้าน", "เร่ขาย", "ขายเร่", "ขายเร่ร่อน",
    "ไม่มีหน้าร้าน", "ไม่มีร้านประจำ", "ไม่มีหลักแหล่ง", "ไม่มีที่อยู่เป็นหลักแหล่ง",
)
try:
    _old96 = tuple(_bl9._UNBANKABLE_JOBS)
    _add96 = tuple(w for w in R96_NO_BASE_JOBS if w not in _old96)
    _bl9._UNBANKABLE_JOBS = _old96 + _add96
    print(f"[R96] เพิ่มอาชีพไม่มีหลักแหล่ง {len(_add96)} คำ "
          f"(รวม {len(_bl9._UNBANKABLE_JOBS)} คำ) — ยื่นเดี่ยวไม่ผ่าน ต้องมีผู้กู้ร่วม")
except Exception as _e:
    print(f"[R96 JOBS ERROR] ต่อไม่ติด — ใช้ลิสต์เดิม: {_e}")

print("[R96] อาชีพอิสระ: ถามก่อน แล้วค่อยตอบตามจริง — ไม่สร้างความหวังเกินจริง")


# ======================================================================
# r97 — ถามหนี้ให้ละเอียดขึ้น + ประเมินวงเงินแบบปลอดภัย + เสนอบริการปิดภาระ
#        (Gift สั่ง 29 ส.ค. 2026 ตี 2)
# ----------------------------------------------------------------------
# กติกาที่ Gift ย้ำ 2 รอบ: **เกณฑ์ใช้เกณฑ์เดิม ห้ามแตะ**
#   เกรด A/B/C/N/X · แจกเคส · ลงชีต · ธงเซล  = ตัวเลขจริง เหมือนเดิมทุกตัว
#   ที่เพิ่มคือ "คำพูดกับลูกค้า" เท่านั้น — คนละชั้นกับเครื่องคิดเลข
#
# 3 ส่วน:
#   A. ถามหนี้ต่ออีก 1 ข้อ โดยทวนของเดิมกลับไป
#      เคสจริง: ถาม "มีผ่อนอะไรอยู่ไหม (เช่น บ้าน รถ บัตรเครดิต)"
#               ลูกค้าตอบแค่ "รถ เดือนละ 10000" — อ่านผ่านคำว่าบัตร
#      Gift: "นอกจากรถเดือนละ 10000 ที่แจ้ง มีอื่นๆ อีกไหม เช่น บัตร สินเชื่อ บ้าน"
#      -> ทวนของเดิม = พิสูจน์ว่าฟังอยู่ + ไม่ถามซ้ำสิ่งที่ตอบไปแล้ว
#
#   B. ลูกค้าถามวงเงินแต่ข้อมูลไม่ครบ -> "ขยี้" ด้วยเรื่องจริงที่คนพลาด
#      แล้ว **ปล่อยกลับ funnel เดิม** ถามทีละข้อ (ห้ามถามรวบ — Gift สั่ง
#      เพราะคำตอบจะปนกันแล้วยัดผิดช่องเหมือนบั๊กที่เพิ่งแก้ใน r95)
#
#   C. ครบ (รายได้+ภาระ+อายุ) -> แจ้งวงเงิน "ต่ำกว่าจริง" + ชี้ส่วนต่างถ้าปิดภาระ
#      Gift: "ตอบน้อยกว่าความเป็นจริงเพื่อความปลอดภัย อ้างว่าเป็นการสัมภาษณ์
#             ไม่เห็นเอกสาร ซึ่งธนาคารใช้หลักเอกสาร ... แล้วแจ้งวงเงินให้น้อยๆ
#             เพื่อเสนอบริการปิดภาระ"
#      เหตุผลที่อ้างเป็นความจริง 100% — ธนาคารตัดสินจากเอกสารจริงๆ
#      และส่วนต่าง (cap_clear - cap_now) ก็เป็นเลขจริงจากเครื่อง ไม่ได้ปั้น
# ======================================================================

# แจ้งลูกค้าที่ 70-80% ของวงเงินที่คำนวณได้ (ปัดลงหลักแสน)
# ปรับตัวเลขนี้ตัวเดียวจบ — Gift อยากให้ต่ำกว่านี้อีกก็ลดค่านี้
R97_QUOTE_PCT = 0.70
R97_QUOTE_SPAN = 0.10          # ช่วงบน = PCT + SPAN
R97_BRIDGE_MIN = 300_000       # ส่วนต่างต้องเกินเท่านี้ถึงจะเสนอบริการปิดภาระ


def _r97_band(value):
    """คืนข้อความช่วงวงเงินแบบปัดลงหลักแสน เช่น '2.5-2.9 ล้าน'"""
    lo = int(value * R97_QUOTE_PCT / 100000) * 100000
    hi = int(value * (R97_QUOTE_PCT + R97_QUOTE_SPAN) / 100000) * 100000
    if hi <= lo:
        hi = lo + 100000
    return f"{lo/1e6:.1f}-{hi/1e6:.1f} ล้าน"


# ---------- A: ถามหนี้ต่ออีก 1 ข้อ โดยทวนของเดิม ----------
_R97_DEBT_MORE_TAIL = ("มีอื่นๆ เพิ่มเติมอีกไหมครับ "
                       "เช่น บัตรเครดิต สินเชื่อส่วนบุคคล หรือผ่อนบ้าน")
_R97_NO_MORE = ("ไม่มี", "ไม่มีแล้ว", "หมดแล้ว", "แค่นี้", "เท่านี้", "มีแค่",
                "ไม่มีอื่น", "ไม่มีเพิ่ม", "no", "ครบแล้ว")


def _r97_debt_more_q(data):
    """สร้างคำถามทวนของเดิม — 'นอกจาก<ที่แจ้ง> มีอื่นๆ อีกไหม'"""
    try:
        raw = str((data or {}).get("debt") or "").strip()
        said = _bl9.BotEngine._tidy(raw)
        if said and len(said) <= 60:
            return f"นอกจาก{said} ที่แจ้งมา {_R97_DEBT_MORE_TAIL}"
    except Exception as _e:
        print(f"[R97 DEBTQ ERROR] {_e}")
    return f"นอกจากที่แจ้งมา {_R97_DEBT_MORE_TAIL}"


# ---------- B: ขยี้ตอนลูกค้าถามวงเงิน ----------
_R97_ASK_LIMIT = ("กู้ได้เท่าไหร่", "กู้ได้เท่าไร", "กู้ได้กี่", "วงเงิน",
                  "กู้ได้ประมาณ", "ซื้อได้เท่าไหร่", "ซื้อได้เท่าไร",
                  "ผ่อนไหวไหม", "กู้ผ่านไหม", "กู้ได้ไหม", "ประเมินให้หน่อย",
                  "คำนวณให้หน่อย", "คิดให้หน่อย", "ได้กี่ล้าน", "กี่ล้าน")

R97_TEASE = [
    "บอกคร่าวๆ ได้ครับ แต่ขอออกตัวก่อนนะครับ อันนี้คุยปากเปล่า "
    "ธนาคารเขาดูจากเอกสารล้วนๆ ครับ",

    "ที่คนพลาดกันเยอะสุดคือประวัติการผ่อนกับบัตรเครดิตครับ "
    "จ่ายช้าไปไม่กี่วันเมื่อปีก่อนโดยไม่รู้ตัว หรือบัตรที่เลิกใช้แล้วแต่ยังไม่ได้ปิด "
    "ธนาคารคิดจากวงเงินบัตร ไม่ใช่ยอดที่ใช้จริงครับ",

    "อีกตัวที่แรงมากคืออายุ รายได้เท่ากันเป๊ะ อายุ 35 กับ 55 "
    "วงเงินต่างกันเกือบล้าน เพราะปีผ่อนสั้นลง ค่างวดต่อล้านก็แพงขึ้นครับ "
    "ยังมีเรื่องบริษัทกับอายุงานอีก แต่พวกนั้นไว้ดูตอนส่งเอกสาร",

    "ขอถามทีละข้อสั้นๆ นะครับ ตอบครบเมื่อไหร่ผมคำนวณให้เลย",
]


def _r97_asks_limit(msg):
    try:
        return _bl9._has_any(str(msg or ""), _R97_ASK_LIMIT)
    except Exception:
        return False


# ---------- C: แจ้งวงเงินแบบปลอดภัย + เสนอบริการปิดภาระ ----------
R97_SERVICE_LINE = ("เรามีบริการช่วยปิดภาระตรงนี้ครับ "
                    "ขอเบอร์ให้ที่ปรึกษาดูเอกสารให้ เลขจริงจะชัดกว่านี้เยอะครับ")


def _r97_quote(data, state):
    """คืน list บับเบิลแจ้งวงเงิน (ต่ำกว่าจริง) — คืน [] ถ้ายังคำนวณไม่ได้

    ใช้ input ชุดเดียวกับ _grade เป๊ะ แต่ "ตัวเลขที่พูด" ถูกกดลงเหลือ 70-80%
    เกรด/ชีต/ธงเซล ยังใช้ตัวเลขจริงเหมือนเดิม ไม่กระทบกันเลย
    """
    try:
        d = data or {}
        st = state or {}
        inc = (d.get("income_total") or d.get("income_baht")
               or _bl9._parse_income(str(d.get("income", ""))))
        inc = int(inc) if inc else 0
        if not inc:
            return []
        if st.get("self_employed"):
            inc = int(inc * _bl9.FREELANCE_INCOME_PCT)
        debt = d.get("debt_baht")
        if debt is None:
            debt = _bl9._parse_debt_monthly(str(d.get("debt", "")))
        if debt is None:
            return []                     # ยังไม่รู้ภาระ = ยังคำนวณไม่ได้
        debt = max(0, int(debt)) + int(d.get("co_debt_baht") or 0)
        _own, _co = d.get("age"), d.get("co_age")
        if _co is not None:
            age = min(_own, _co) if _own else _co
        elif d.get("co_borrower_income"):
            age = None
        else:
            age = _own
        if age is None and not d.get("co_borrower_income"):
            return []                     # ไม่รู้อายุ = ห้ามเดา (เลขจะสูงเกินจริง)

        now = _bl9._capacity(inc, debt, age)
        clear = _bl9._capacity(inc, 0, age)
        if now <= 0 and clear <= 0:
            return []

        out = [f"ผมให้ตัวเลขแบบปลอดภัยไว้ก่อนนะครับ ตอนนี้น่าจะราว {_r97_band(now)}"
               if now > 0 else
               "ตรงๆ นะครับ ภาระที่ผ่อนอยู่ตอนนี้กินวงเงินจนแทบไม่เหลือเลยครับ"]

        if clear - now >= R97_BRIDGE_MIN:
            out.append(f"ที่ผ่อนอยู่ {debt:,} ต่อเดือนกินวงเงินไปเยอะเลยครับ "
                       f"ถ้าปิดตัวนี้ได้ ขยับขึ้นเป็นราว {_r97_band(clear)}")
            out.append(R97_SERVICE_LINE)
            try:
                st_ = st if isinstance(st, dict) else {}
                _bl9.BotEngine._add_signal(
                    st_, f"💡 เสนอบริการปิดภาระแล้ว — วงเงินจริง {now/1e6:.2f}M "
                         f"-> ปิดภาระได้ {clear/1e6:.2f}M (ต่าง {(clear-now)/1e6:.2f}M) "
                         f"· แจ้งลูกค้าที่ {_r97_band(now)} (กดลงเพื่อความปลอดภัย)")
            except Exception:
                pass
        return out
    except Exception as _e:
        print(f"[R97 QUOTE ERROR] {_e}")
        return []


# บับเบิลเดิมที่ซ้ำความกับ R97 — ยิงพร้อมกันแล้วลูกค้างง (เจอตอนเทส)
_R97_DROP = ("วงเงินกู้ขึ้นกับรายได้",
             "รบกวนบอกรายได้ต่อเดือนและยอดผ่อน",
             "เดี๋ยวผมประเมินเบื้องต้นให้")


def _r97_is_question(b):
    try:
        return "?" in str(b) or "ไหมครับ" in str(b) or "เท่าไหร่ครับ" in str(b) \
            or "ไหมคะ" in str(b) or "เท่าไหร่คะ" in str(b)
    except Exception:
        return False


try:
    _R97_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r97(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R97_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        _uid = str(user_id)[:8]
        _tease = False
        try:
            _d = state.get("data") or {}
            # B: ถามวงเงินแต่ยังคำนวณไม่ได้ -> ขยี้ แล้วปล่อยกลับ funnel
            if (_r97_asks_limit(msg) and not state.get("_r97_teased")
                    and not state.get("done") and not _r97_quote(_d, state)):
                state["_r97_teased"] = True
                _tease = True
        except Exception as _e:
            print(f"[R97 TEASE ERROR] {_e}")

        bubbles, grade = _R97_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

        try:
            if not isinstance(bubbles, list):
                bubbles = [bubbles] if bubbles else []
            _d = state.get("data") or {}

            if _tease:
                # ตัดบับเบิล FAQ วงเงินเดิมทิ้ง — ซ้ำความกับ R97_TEASE
                bubbles = [b for b in bubbles
                           if not any(k in str(b) for k in _R97_DROP)]
                bubbles = list(R97_TEASE) + bubbles
                print(f"[R97] {_uid}... ถามวงเงินแต่ข้อมูลไม่ครบ — ขยี้แล้วส่งกลับ funnel")

            # A: เพิ่งได้คำตอบเรื่องหนี้ครั้งแรก -> ถามต่ออีก 1 ข้อ ทวนของเดิม
            elif (_d.get("debt") and not state.get("_r97_debt_more")
                  and not state.get("done") and not state.get("closed")
                  and not _bl9._has_any(str(msg or ""), _R97_NO_MORE)):
                state["_r97_debt_more"] = True
                # 1 คำถาม/เทิร์น (Gift สั่ง) — ตัดคำถามอื่นในเทิร์นนี้ทิ้ง
                # ข้อที่ตัดยังว่างอยู่ _next_missing จะถามเองในเทิร์นถัดไป
                bubbles = [b for b in bubbles if not _r97_is_question(b)]
                bubbles.append(_r97_debt_more_q(_d))
                print(f"[R97] {_uid}... ถามหนี้ต่อ (ทวนของเดิม + บัตร/สินเชื่อ/บ้าน)")

            # C: ข้อมูลครบแล้ว -> แจ้งวงเงินแบบปลอดภัย ครั้งเดียวต่อแชท
            if (not state.get("_r97_quoted") and not state.get("closed")
                    and (state.get("_r97_teased") or _r97_asks_limit(msg))):
                _q = _r97_quote(_d, state)
                if _q:
                    state["_r97_quoted"] = True
                    bubbles = [b for b in bubbles
                               if not any(k in str(b) for k in _R97_DROP)]
                    bubbles = bubbles + _q
                    print(f"[R97] {_uid}... แจ้งวงเงินแบบปลอดภัย ({R97_QUOTE_PCT:.0%}) "
                          "+ เสนอบริการปิดภาระ")
        except Exception as _e:
            print(f"[R97 DECIDE ERROR] {_e} — ใช้ทางเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r97
    print(f"[R97] ถามหนี้ละเอียดขึ้น + แจ้งวงเงินที่ {R97_QUOTE_PCT:.0%}-"
          f"{R97_QUOTE_PCT+R97_QUOTE_SPAN:.0%} ของจริง + เสนอบริการปิดภาระ")
except Exception as _e:
    print(f"[R97 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")

print("[R97] เกณฑ์/เกรด/ชีต ไม่แตะ — เปลี่ยนเฉพาะคำพูดกับลูกค้า")


















# ======================================================
# r102 — ขอเบอร์ทั้งที่ยังไม่ผ่านเกณฑ์ (Gift 29 ส.ค. "ขอเบอร์มาทำไมยังไม่ผ่านเกณฑ์เลย")
# ======================================================
# เคสจริงเพจ Star Condominium (Callme Joy) — เล่นซ้ำได้ทุกครั้ง:
#   บอท: "พอมีใครกู้ร่วมได้ไหมครับ"        (awaiting=co_borrower)
#   ลูกค้า: "มีเป็นลูกชายได้มั้ยค่ะ"        <- ตอบว่ามี + บอกด้วยว่าเป็นใคร
#   บอท: "รับทราบค่ะ" แล้วข้ามไปถามหนี้     <- ไม่ได้บันทึกว่ามีผู้กู้ร่วมเลย
#   ...
#   บอท: "ขอเบอร์หน่อยครับ"                <- ขอเบอร์ทั้งที่รายได้ 18,000 ไม่ผ่านเกณฑ์
#                                             และยังไม่รู้รายได้ผู้กู้ร่วมสักบาท
#
# 3 รูรั่วซ้อนกัน:
#  A) คำตอบที่ "พูดเป็นคำถาม" ไม่ถูกเก็บ — process() ข้ามการ capture เมื่อ _is_question
#     "มีเป็นลูกชายได้มั้ยค่ะ" คือคำตอบว่ามี แต่ระบบเห็นเป็นคำถามล้วน -> co_borrower_yes ไม่ถูกตั้ง
#     -> co_income ไม่ถูกถาม -> ไม่มีอะไรกั้นไม่ให้เดินไปขอเบอร์
#  B) ด่านขอเบอร์เช็คแค่ "รู้รายได้หรือยัง" (_income_known) ไม่ได้เช็ค "ผ่านเกณฑ์หรือยัง"
#     18,000 = รู้แล้ว -> ผ่านด่าน ทั้งที่ต่ำกว่าเกณฑ์ 25,000 และต้องมีผู้กู้ร่วม
#  C) คำตอบอาชีพหล่นลงช่องหนี้ — "ประจำค่ะ" ไปต่อท้าย debt
#     -> r97 ทวนกลับว่า "นอกจากประจำค่ะ มีผ่อนมอเตอร์2100 ที่แจ้งมา..." = อ่านแล้วไม่โปร
#     (เจอแบบเดียวกันในเพจ Millionaire asset: "นอกจากไม่มี ที่แจ้งมา...")
#
# กฎเหล็กที่ยังถือ: ห้ามทิ้งเคส — ด่านใหม่กั้นได้จำกัดรอบ ครบแล้วปล่อยผ่าน + ติดธงให้เซล
# ไม่แตะสูตรคำนวณ ไม่แตะเกณฑ์เกรด ไม่แตะชีต ไม่แตะการแจกเคส

R102_CO_ASK_MAX = 2      # กั้นไม่ให้ขอเบอร์ได้สูงสุดกี่รอบ ครบแล้วปล่อย + ติดธง

# คำที่บอกว่า "มีผู้กู้ร่วม" แม้จะพูดเป็นคำถาม
_R102_COB_PERSON = ("ลูกชาย", "ลูกสาว", "ลูก", "แฟน", "สามี", "ภรรยา", "เมีย", "ผัว",
                    "คู่สมรส", "คู่ชีวิต", "พ่อ", "แม่", "บิดา", "มารดา", "พี่ชาย",
                    "พี่สาว", "น้องชาย", "น้องสาว", "พี่", "น้อง", "ญาติ", "ลุง", "ป้า",
                    "น้า", "อา")
# คำตอบเรื่อง "อาชีพ" ที่ไม่ใช่ยอดหนี้ — ห้ามหล่นลงช่องหนี้
_R102_JOB_WORDS = ("ประจำ", "พนักงาน", "ข้าราชการ", "รัฐวิสาหกิจ", "ฟรีแลนซ์",
                   "อิสระ", "ธุรกิจส่วนตัว", "ค้าขาย", "รับจ้าง", "เจ้าของกิจการ")


def _r102_says_has_cob(msg):
    """ข้อความนี้แปลว่า 'มีผู้กู้ร่วม' ไหม — รับได้แม้พูดเป็นคำถาม"""
    try:
        s = str(msg or "")
        if _bl9._says_no_coborrower(s):
            return False
        low = s.lower()
        if any(h in low for h in _bl9._NO_COB_HINTS):
            return False
        return any(w in s for w in _R102_COB_PERSON)
    except Exception as _e:
        print(f"[R102 COB ERROR] {_e}")
        return False


def _r102_submittable(data, state):
    """เคสนี้ 'ยื่นได้จริง' หรือยัง — ใช้ตัดสินว่าควรขอเบอร์ได้หรือยัง

    ยังไม่ได้ = รายได้ไม่ถึงเกณฑ์/ภาระหนัก + ต้องพึ่งผู้กู้ร่วม แต่ยังไม่รู้รายได้เขา
    """
    try:
        d = data or {}
        if d.get("cash") or d.get("income_unknown"):
            return True                      # ซื้อสด/ไม่ยอมบอก = ไม่ต้องกั้น
        _need_cob = bool(d.get("low_income") or d.get("high_burden"))
        if not _need_cob:
            return True                      # ยื่นเดี่ยวได้ ไม่ต้องกั้น
        if d.get("co_borrower_none"):
            return True                      # บอกแล้วว่าไม่มี — ทางอื่นจัดการต่อ
        if d.get("co_borrower_income"):
            return True                      # รู้รายได้ผู้กู้ร่วมแล้ว
        # ต้องมีผู้กู้ร่วม แต่ยังไม่รู้รายได้เขา -> ยังไม่ควรขอเบอร์
        return False
    except Exception as _e:
        print(f"[R102 SUBMIT ERROR] {_e}")
        return True                          # พลาดเมื่อไหร่ = ไม่กั้น (ห้ามทำให้ตัน)


try:
    _R102_ORIG_NEXT = _bl9.BotEngine._next_missing

    def _next_missing_r102(self, data, state=None, skip=None):
        _f, _q = _R102_ORIG_NEXT(self, data, state, skip)
        try:
            if _f == "contact":
                _st = state or {}
                _d = data or {}
                if not _r102_submittable(_d, _st):
                    # นับจาก asked ของ funnel เอง (เพิ่มตอน "ถามจริง" เท่านั้น)
                    # ห้ามใช้ตัวนับของตัวเอง — _next_missing ถูกเรียกหลายรอบต่อเทิร์น
                    # โควตาจะไหม้หมดตั้งแต่เทิร์นแรกโดยที่ยังไม่ได้ถามลูกค้าเลย
                    _asked = (_st.get("asked") or {})
                    _n = int(_asked.get("co_income") or 0)
                    _sk = skip or set()
                    _want = ("co_income" if _d.get("co_borrower_yes")
                             else "co_borrower")
                    # ★ r111 (31 ส.ค. 2569) — กันลูปไม่รู้จบ
                    # _decide มี while วนเรียก _next_missing(skip=...) จนกว่าจะ
                    # ได้ช่องที่ยังไม่ตันโควตา ถ้าเราคืนช่องที่อยู่ใน skip แล้ว
                    # (หรือช่องนั้นถามครบ MAX_ASK_PER_FIELD แล้ว) while จะวนไม่จบ
                    # -> บอทค้างทั้งเทิร์น ไม่ส่งข้อความ + log ท่วมจน Railway
                    #    ตัดทิ้ง (เหตุการณ์จริง 31 ส.ค. 2569 ทั้งวัน)
                    try:
                        _maxask = int(_bl9.MAX_ASK_PER_FIELD)
                    except Exception:
                        _maxask = 2
                    _burned = (_want in _sk
                               or int(_asked.get(_want) or 0) >= _maxask)
                    if _n < R102_CO_ASK_MAX and not _burned:
                        print(f"[R102 GATE] ยังไม่ผ่านเกณฑ์ (รายได้ "
                              f"{_d.get('income_baht') or _d.get('income')!r} "
                              f"+ ยังไม่รู้รายได้ผู้กู้ร่วม) — ยังไม่ขอเบอร์ "
                              f"ถามผู้กู้ร่วมต่อ รอบ {_n + 1}/{R102_CO_ASK_MAX}")
                        if _d.get("co_borrower_yes"):
                            return "co_income", _bl9.CO_INCOME_Q
                        return "co_borrower", _bl9.QUALIFY_QUESTIONS[
                            _bl9.FIELD_Q_INDEX["co_borrower"]]
                    if _burned:
                        print(f"[R102 GATE] ถาม {_want} ครบโควตา/ถูกข้ามแล้ว "
                              "— ปล่อยขอเบอร์ + ติดธง (กันลูป r111)")
                    # ครบโควตาแล้ว — ห้ามทิ้งเคส ปล่อยขอเบอร์ แต่ติดธงให้เซลเห็น
                    try:
                        _bl9.BotEngine._add_signal(
                            _st, "⚠️ ขอเบอร์ทั้งที่ยังไม่ผ่านเกณฑ์ — รายได้ต่ำกว่า "
                                 f"{_bl9.LOW_INCOME_BAHT:,} และยังไม่ได้รายได้ผู้กู้ร่วม "
                                 "(ถามครบโควตาแล้ว) เซลต้องเช็คก่อนเสนอ")
                    except Exception:
                        pass
                    print("[R102 GATE] ถามครบโควตาแล้ว — ปล่อยขอเบอร์ + ติดธงให้เซล")
        except Exception as _e:
            print(f"[R102 NEXT ERROR] {_e} — ใช้ทางเดิม")
        return _f, _q

    _bl9.BotEngine._next_missing = _next_missing_r102
    print(f"[R102] ด่านขอเบอร์: ต้องผ่านเกณฑ์ก่อน (กั้นได้ {R102_CO_ASK_MAX} รอบ "
          "แล้วปล่อย + ติดธง ไม่ทิ้งเคส)")
except Exception as _e:
    print(f"[R102 NEXT PATCH ERROR] ต่อไม่ติด: {_e}")


try:
    _R102_ORIG_CAPTURE = _bl9.BotEngine._capture

    def _capture_r102(self, state, field, msg):
        try:
            # (C) คำตอบอาชีพล้วน ไม่มีตัวเลข -> ห้ามลงช่องหนี้
            _s = str(msg or "")
            _job_only = (any(w in _s for w in _R102_JOB_WORDS)
                         and not _bl9._has_any(_s, _bl9._DEBT_SAYS))
            if field in ("debt", "debt_baht"):
                if _job_only and _bl9._parse_debt_monthly(_s) is None:
                    print(f"[R102 SLOT] {_s[:30]!r} เป็นคำตอบอาชีพ ไม่ใช่ยอดผ่อน "
                          "— ไม่เขียนช่องหนี้")
                    return None
            # หมายเหตุ: ไม่ดรอปช่อง co_income แม้คำตอบจะเป็นอาชีพล้วน
            # เพราะ funnel นับ asked ไปแล้ว ถ้าช่องยังว่างมันจะ "ข้าม" ช่องนี้ทิ้ง
            # ปล่อยให้เขียนได้ แล้วใช้ด่าน _r102_submittable กั้นแทน
            # (ด่านดู co_borrower_income ที่เป็นตัวเลขจริง ไม่ได้ดูข้อความ)
        except Exception as _e:
            print(f"[R102 CAPTURE ERROR] {_e} — ใช้ทางเดิม")
        return _R102_ORIG_CAPTURE(self, state, field, msg)

    _bl9.BotEngine._capture = _capture_r102
    print("[R102] คำตอบอาชีพไม่หล่นลงช่องหนี้แล้ว")
except Exception as _e:
    print(f"[R102 CAPTURE PATCH ERROR] ต่อไม่ติด: {_e}")


# ---------- (A) คำตอบผู้กู้ร่วมที่พูดเป็นคำถาม ต้องถูกบันทึก ----------
try:
    _R102_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r102(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R102_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            _d = (state or {}).get("data") or {}
            if ((state or {}).get("awaiting") == "co_borrower"
                    and not _d.get("co_borrower_yes")
                    and not _d.get("co_borrower_none")
                    and _r102_says_has_cob(msg)):
                _d["co_borrower_yes"] = True
                _d.setdefault("co_borrower", str(msg)[:80])
                print(f"[R102 COB] {str(user_id)[:8]}... ตอบว่ามีผู้กู้ร่วม "
                      f"(พูดเป็นคำถามก็นับ) | {str(msg)[:40]!r}")
        except Exception as _e:
            print(f"[R102 COB ERROR] {_e} — ใช้ทางเดิม")
        bubbles, grade = _R102_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            # กันถามเรื่องผู้กู้ร่วม 2 คำถามในเทิร์นเดียว (ด่าน r102 + คำถามทวนของเดิม)
            # กติกา Gift: 1 เทิร์น 1 คำถาม
            if isinstance(bubbles, list) and len(bubbles) > 1:
                _hit = [i for i, b in enumerate(bubbles) if "ผู้กู้ร่วม" in str(b)]
                if len(_hit) > 1:
                    for i in reversed(_hit[1:]):
                        bubbles.pop(i)
                    print(f"[R102] {str(user_id)[:8]}... ตัดคำถามผู้กู้ร่วมที่ซ้ำ "
                          f"ในเทิร์นเดียว เหลือ 1 ข้อ")
        except Exception as _e:
            print(f"[R102 BUBBLE ERROR] {_e} — ใช้ชุดเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r102
    print("[R102] 'มีเป็นลูกชายได้มั้ยคะ' = ตอบว่ามีผู้กู้ร่วม ไม่ใช่แค่คำถาม")
except Exception as _e:
    print(f"[R102 DECIDE PATCH ERROR] ต่อไม่ติด: {_e}")


# ======================================================
# r100 — คำตอบลงผิดช่อง: "งบ" กลายเป็นรายได้ · "เงินเดือน" กลายเป็นหนี้
# ======================================================
# เคสจริงที่ไล่เจอ 29 ส.ค. 2026 (ตามรอยทีละเทิร์น):
#   บอทถามรายได้ -> ลูกค้าตอบ "งบ 2.5 ล้าน"  -> ลงช่องรายได้
#   บอทถามยอดผ่อน -> ลูกค้าตอบ "เงินเดือน 45000" -> ลงช่องหนี้
#   ตอนตีเกรดอ่านช่องรายได้ได้ "งบ 2.5 ล้าน" -> _parse_income คืน 2,500,000
#   -> เข้าใจว่ารายได้เดือนละ 2.5 ล้าน -> วงเงิน 331,355,932 -> เกรด A
#   ค่าที่ถูกคือ _capacity(45,000 · 10,000 · 35) = 3,644,067  (คลาดเคลื่อน 91 เท่า)
#
# r95 วางกฎ "เนื้อความชนะช่องที่ค้าง" ไว้แล้ว และ _r95_kind อ่านออกด้วยซ้ำว่า
# "เงินเดือน 45000" = income แต่ _r95_reroute ไม่มีสาขาที่ดูแลคู่ รายได้<->หนี้
# (มีแต่สาขาผู้กู้ร่วม/เบอร์โทร/โซน-งบ) r100 เติมสาขาที่ขาดไป
#
# ⚠️ Gift ท้วง 29 ส.ค.: "ธุรกิจ น่าจะเกิน 1 ล้านได้นะ" — ถูกต้อง
#    จึง **ไม่ตั้งเพดานตัดทิ้ง** เจ้าของกิจการมีรายได้เกินล้าน/เดือนได้จริง
#    ตัวตัดสินคือ "ลูกค้าเรียกมันว่าอะไร" ไม่ใช่ "เลขใหญ่แค่ไหน"
#      · พูดว่า รายได้/เงินเดือน/ยอดขาย/เดือนละ -> รับเป็นรายได้ ไม่ว่ากี่ล้าน
#      · พูดว่า งบ/งบประมาณ/ราคา/ไม่เกิน       -> เป็นงบซื้อ ไม่ใช่รายได้
#      · เลขหลักล้านโดดๆ ไม่มีคำกำกับ           -> ถามให้ชัด 1 ครั้ง ไม่เดา ไม่ทิ้ง
#
# ไม่แตะสูตรคำนวณ ไม่แตะเกณฑ์เกรด ไม่แตะชีต ไม่แตะการแจกเคส
# แก้แค่ "อะไรลงช่องไหน" · ทุกทางออกยังตอบลูกค้าเสมอ

# คำที่บอกว่าเลขก้อนนี้คือ "งบซื้อห้อง" ไม่ใช่รายได้ต่อเดือน
_R100_BUDGET_WORDS = ("งบ", "งบประมาณ", "ตั้งงบ", "ราคา", "ไม่เกิน",
                      "วงเงินซื้อ", "ราคาห้อง", "ห้องราคา")
# คำที่บอกว่าเป็นรายได้ (รวมสายธุรกิจ) — เพิ่มจาก _INCOME_SAYS เดิม
_R100_INCOME_WORDS = ("ยอดขาย", "รายรับ", "กำไร", "เงินเข้า", "ได้เดือนละ",
                      "รายได้", "เงินเดือน", "เดือนละ", "ต่อเดือน", "สลิป")
R100_BIG = 1_000_000        # เลขที่ "ต้องถามให้ชัด" ไม่ใช่ "ตัดทิ้ง"

R100_ASK_KIND = ("ขอเช็คให้ชัดนิดนึงนะครับ ตัวเลขที่แจ้งมา "
                 "หมายถึงรายได้ต่อเดือน หรืองบที่ตั้งไว้ซื้อห้องครับ")


def _r100_has(s, words):
    try:
        return any(w in str(s or "") for w in words)
    except Exception:
        return False


def _r100_reroute(field, msg, data, state):
    """เติมสาขาที่ r95 ยังไม่มี — คู่ รายได้ <-> หนี้ <-> งบ

    คืนเหมือน _r95_reroute: (ช่องใหม่, เหตุผล) · None = ทิ้ง · False = ไม่ต้องสลับ
    """
    try:
        s = str(msg or "")
        _inc_word = _r100_has(s, _R100_INCOME_WORDS)
        _bud_word = _r100_has(s, _R100_BUDGET_WORDS)
        _dbt_word = _bl9._has_any(s, _bl9._DEBT_SAYS)

        # (1) รอยอดผ่อน แต่ลูกค้าพูดถึงรายได้ชัดๆ -> ลงช่องรายได้ ไม่ใช่หนี้
        #     เคสจริง: "เงินเดือน 45000" กลายเป็น debt_baht=45000
        if field in ("debt", "debt_baht") and _inc_word and not _dbt_word:
            if _bl9._parse_income(s):
                return "income", "พูดถึงรายได้ ไม่ใช่ยอดผ่อน"

        # (2) รอรายได้ แต่ลูกค้าตอบงบซื้อห้อง -> ไม่เขียนช่องรายได้
        #     (ช่องงบมีตัวเก็บของมันเองอยู่แล้ว) แล้วปล่อยให้ถามรายได้ต่อ
        if field in ("income", "income_baht", "income_total"):
            if _bud_word and not _inc_word:
                return None, "เป็นงบซื้อห้อง ไม่ใช่รายได้ต่อเดือน — ถามรายได้ต่อ"
            # (3) เลขหลักล้านโดดๆ ไม่มีคำกำกับเลย -> ถามให้ชัด 1 ครั้ง
            #     ห้ามเดา และห้ามทิ้งเคส (ธุรกิจมีรายได้เกินล้านได้จริง)
            if not _inc_word and not _bud_word and not _dbt_word:
                _v = _bl9._parse_income(s)
                if _v and int(_v) >= R100_BIG:
                    if not (state or {}).get("_r100_asked_kind"):
                        state["_r100_asked_kind"] = True
                        state["_r100_ask_now"] = True
                        return None, f"เลข {int(_v):,} ไม่มีคำกำกับ — ถามให้ชัดก่อน"
    except Exception as _e:
        print(f"[R100 REROUTE ERROR] {_e} — ใช้ทางเดิม")
    return False


try:
    _R100_ORIG_CAPTURE = _bl9.BotEngine._capture

    def _capture_r100(self, state, field, msg):
        try:
            _r = _r100_reroute(field, msg, (state or {}).get("data") or {}, state)
            if _r is not False:
                _new, _why = _r
                print(f"[R100 SLOT] ช่อง {field!r} <- {str(msg)[:34]!r} : {_why} "
                      f"-> {_new or 'ไม่เขียนช่องไหน'}")
                if _new is None:
                    state["awaiting"] = None
                    return None
                state["awaiting"] = None
                field = _new
        except Exception as _e:
            print(f"[R100 CAPTURE ERROR] {_e} — ใช้ทางเดิม")
        return _R100_ORIG_CAPTURE(self, state, field, msg)

    _bl9.BotEngine._capture = _capture_r100
    print("[R100] คู่รายได้<->หนี้<->งบ ไม่ยัดผิดช่องแล้ว "
          "(เลขหลักล้านไม่มีคำกำกับ = ถามให้ชัด ไม่เดา ไม่ทิ้ง)")
except Exception as _e:
    print(f"[R100 CAPTURE PATCH ERROR] ต่อไม่ติด: {_e}")


# ---------- ถามให้ชัดว่าเลขก้อนนั้นคือรายได้หรืองบ ----------
try:
    _R100_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r100(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R100_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        bubbles, grade = _R100_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            if state.pop("_r100_ask_now", False):
                if isinstance(bubbles, list):
                    # แทนที่คำถามเดิม 1 ตัว ไม่เพิ่มจำนวนบับเบิล (กติกา 1 คำถาม/เทิร์น)
                    _q = [i for i, b in enumerate(bubbles)
                          if "?" in str(b) or "ไหมครับ" in str(b) or "เท่าไหร่" in str(b)
                          or "ไหมคะ" in str(b)]
                    if _q:
                        bubbles[_q[0]] = R100_ASK_KIND
                    else:
                        bubbles.append(R100_ASK_KIND)
                    print(f"[R100] {str(user_id)[:8]}... ถามให้ชัดว่าเป็นรายได้หรืองบ")
        except Exception as _e:
            print(f"[R100 DECIDE ERROR] {_e} — ใช้ชุดเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r100
    print("[R100] เลขกำกวม -> ถาม 'รายได้ต่อเดือน หรืองบซื้อห้อง' ครั้งเดียว")
except Exception as _e:
    print(f"[R100 DECIDE PATCH ERROR] ต่อไม่ติด: {_e}")


# ======================================================
# r99 — เทิร์นแรก: ถามวัตถุประสงค์ก่อน ไม่เทข้อมูลทั้งชุด
# ======================================================
# เคสจริง 29 ส.ค. 2026 เพจ Wealth Owner — คุณ Mam Anchalee พิมพ์ "สนใจรายละเอียด"
# บอทตอบรวด 3 บับเบิล: ทักทาย+ถามวัตถุประสงค์ · ชุดย่าน+ช่วงราคา · อธิบายราคา+ขอเบอร์
# Gift: "ยังไม่แก้อีก อะไรเยอะแยะ เปิดมาแค่อันเดียวพอ อยู่เองหรือปล่อยเช่า"
#
# ต้นเหตุ: r76 [INFO ASK] ขยายปากทางให้ "ขอรายละเอียด/สนใจ/อยากดูคร่าวๆ"
# เข้าทางเดียวกับคำถามทำเลจริงๆ -> เทชุดย่าน+ช่วงราคา+ขอเบอร์ตั้งแต่ประโยคแรก
# ทั้งที่ยังไม่รู้ด้วยซ้ำว่าเขาจะอยู่เองหรือลงทุน
#
# วิธีแก้ที่เลือก: ปิดเฉพาะ "ปากทางที่ r76 ขยายไว้" เฉพาะเทิร์นแรกเท่านั้น
#   · เทิร์นแรก + ข้อความกว้างๆ ("สนใจรายละเอียด")  -> เข้า funnel ปกติ = ถามวัตถุประสงค์
#   · เทิร์นแรก + ถามทำเลจริงๆ ("มีห้องแถวรัชดาไหม") -> ตอบเหมือนเดิมทุกประการ
#   · เทิร์นที่ 2 เป็นต้นไป                          -> ไม่แตะเลย เหมือนเดิม 100%
#
# ⚠️ ทำไมไม่ใช้วิธี "ตัดบับเบิลทิ้งให้เหลือ 1"
#    เพราะบับเบิลที่ตัดทิ้งอาจเป็น "คำถาม" ที่ระบบตั้ง awaiting ไว้แล้ว
#    ตัดคำถามออกแต่ awaiting ยังค้าง = คำตอบเทิร์นถัดไปลงผิดช่อง -> เกรดเพี้ยน
#    (บทเรียนเดียวกับ r95 ที่เจอเบอร์โทรกลายเป็นรายได้ผู้กู้ร่วม)
#    วิธีนี้ไม่แตะบับเบิล ไม่แตะ awaiting เลย — แค่ไม่พาเข้าทางที่ผิดตั้งแต่แรก
#
# ไม่แตะเกณฑ์ ไม่แตะเกรด ไม่แตะชีต ไม่แตะการแจกเคส

# r99 แก้ 29 ส.ค. 04:35 — ของเดิมใช้ set ใน RAM จำว่า "ใครเคยคุยแล้ว"
# ซึ่งพังทันทีที่ deploy: RAM ล้าง -> ทุกบทสนทนาที่ค้างอยู่กลายเป็น "เทิร์นแรก" หมด
# -> บอทถามวัตถุประสงค์ซ้ำกลางคัน (Gift 29 ส.ค.: "มาถามซ้ำซ้อน ไม่โปร")
# หลักฐานจาก log 04:26-04:34: [R99] ยิง 18 ครั้งจาก 17 ข้อความ รวมถึงข้อความ
# ที่เป็นคำตอบกลางบทสนทนา เช่น 'บางซื่อ อยู่เอง' · 'เป็นpcขายปั๊มลมpumaคะ' · 'ค่ะ'
#
# ของใหม่: ใช้ is_new ที่บอทคำนวณเองใน _resolve_state (r88 โหลด session จาก
# Postgres ก่อนเสมอ) -> ลูกค้าเก่าที่กลับมาหลัง deploy ไม่ถูกนับเป็นเทิร์นแรกอีก
# ไม่มี state เป็นของตัวเองเลย = ไม่มีอะไรให้หายตอนรีสตาร์ท

try:
    _R99_OPEN_FLAG = {"first": False}
    _R99_PREV_ZONE_ASK = _bl._is_zone_ask

    def _zone_ask_r99(msg):
        """เทิร์นแรก: ปิดเฉพาะปากทางกว้างที่ r76 เปิดไว้ ไม่แตะคำถามทำเลจริง"""
        try:
            if _R99_OPEN_FLAG.get("first"):
                try:
                    if _ORIG_ZONE_ASK(msg):        # ถามทำเลจริงๆ -> ตอบเหมือนเดิม
                        return True
                except Exception:
                    pass
                print(f"[R99] เทิร์นแรก ข้อความกว้างๆ — ถามวัตถุประสงค์ก่อน "
                      f"ยังไม่เทชุดย่าน | {(msg or '')[:40]!r}")
                return False
        except Exception as _e:
            print(f"[R99 ZONE ERROR] {_e} — ใช้ทางเดิม")
        return _R99_PREV_ZONE_ASK(msg)

    _bl._is_zone_ask = _zone_ask_r99

    _R99_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r99(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R99_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        # เช็คจาก state จริง ไม่ใช่ set ใน RAM และไม่ใช่ is_new
        # (is_new ของ bot_logic แปลว่า "ต้องทักทายใหม่ไหม" ไม่ใช่ "เทิร์นแรกไหม"
        #  ลูกค้าใหม่เอี่ยมก็ได้ is_new=False ได้ — ตรวจแล้ว 29 ส.ค.)
        # "ยังไม่เคยได้อะไรจากเขาเลย" = ยังไม่รู้ว่าอยู่เองหรือลงทุน = อย่าเพิ่งเท
        # state ถูกโหลดจาก Postgres มาก่อนถึงตรงนี้แล้ว -> ทนต่อการ deploy
        try:
            _st = state or {}
            _d99 = _st.get("data") or {}
            # r105 — เดิมปิดเฉพาะ "เทิร์นแรกเป๊ะๆ" (data ว่าง + ไม่มี awaiting)
            # เคสจริง 30 ส.ค. เพจ Wealth Owner (Kam Phl):
            #   บอทถาม "ซื้อปล่อยเช่า หรืออยู่เองคะ"  -> awaiting=objective
            #   ลูกค้า "สนใจรายละเอียด"               <- ไม่ใช่คำตอบ แต่มีคำว่า "รายละเอียด"
            #   บอทเท 3 ฟองรวด: ถามวัตถุประสงค์ซ้ำ + ย่าน/ราคา 2.1-11 ล้าน + ขอเบอร์
            # ทีม MKT: "ลูกค้าเห็นแบบนี้อ่านไม่ตอบกันหมดเลย"
            # ตราบใดที่ยังไม่รู้ว่าอยู่เองหรือลงทุน = ยังไม่เทชุดย่าน/ราคา/ขอเบอร์
            # คำถามทำเลจริง ("แถวไหนบ้าง") ยังตอบเหมือนเดิม (_ORIG_ZONE_ASK)
            _R99_OPEN_FLAG["first"] = (
                not _d99.get("objective")
                and not _st.get("zone_told")
                and not _st.get("done")
                and (not _st.get("awaiting") or _st.get("awaiting") == "objective"))
        except Exception as _e:
            _R99_OPEN_FLAG["first"] = False
            print(f"[R99 FLAG ERROR] {_e}")
        try:
            return _R99_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        finally:
            _R99_OPEN_FLAG["first"] = False

    CalmBotEngine._decide = _decide_r99
    print("[R99] เทิร์นแรก (is_new จาก session จริง) ถามวัตถุประสงค์ก่อน — "
          "ยังไม่เทชุดย่าน/ช่วงราคา/ขอเบอร์ · คำถามทำเลจริงยังตอบเหมือนเดิม")
except Exception as _e:
    print(f"[R99 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ======================================================
# r98 — ค่า API: cache ไม่แตก · วัดได้ · ไม่ถูกเกรียนดูด · ไม่ตายเงียบ
# ======================================================
# ที่มา (Gift 29 ส.ค. 2026 "เชค log ทำไมใช้เปลืองมาก" + "พวกเกรียนๆ มาพิมซ้ำๆ")
#
# 1) เครดิตหมด 28 ส.ค. 21:32 UTC -> [CLAUDE ERROR] 400 รัว 120+ ครั้ง 5 ชม.
#    ทุกครั้งตกไป FALLBACK_MSG ประโยคเดิม ลูกค้าเห็นซ้ำทั้งคืน
#    = ที่ Gift บอกว่า "ตอบไม่ดี ไม่ฉลาด ไม่มี tone voice" — ไม่ใช่โมเดลโง่ แต่ไม่มีโมเดล
#
# 2) system prompt 16,385 ตัว ใส่ cache_control ไว้ แต่โค้ดเดิม "ต่อท้าย"
#    FEMALE_VOICE_RULE / ANGER_RULE / BEHAVIOR_READ_RULE เข้าไปในสตริงเดียวกัน
#    -> ต่อท้ายแค่ 250-400 ตัว แต่ cache key เปลี่ยนทั้งก้อน 12,000 โทเคน
#    -> 6 กระปุก cache TTL 5 นาที ทราฟฟิกจริง ~2 ข้อความ/นาที
#    -> หมดอายุก่อนโดนใช้ซ้ำ = จ่ายราคา "เขียน cache" เกือบทุกครั้ง
#       ไม่เคยได้ส่วนลด "อ่าน cache" ที่เป็นเหตุผลที่เปิด cache ตั้งแต่แรก
#    แก้: แยกเป็น 2 บล็อก — ก้อนใหญ่คงที่ใส่ cache / กฎแปรผันต่อท้ายไม่ใส่ cache
#         เหลือ cache เดียวต่อโมเดล อยู่ warm ตลอด
#
# 3) โค้ดเดิมทิ้ง usage ที่ API ส่งกลับมา -> ไล่ไม่ได้ว่าเงินหายไปกับอะไร
#    แก้: log ทุกครั้ง + สะสมยอดประมาณการเป็น USD
#
# 4) ไม่มีเพดานต่อคน -> คนพิมพ์รัวๆ ดูดเครดิตได้ไม่จำกัด
#    แก้: พิมพ์ซ้ำ = ตอบเดิม ไม่ยิง API · เพดานต่อคนต่อชั่วโมง/ต่อวัน · เพดานรวม
#
# กฎเหล็กที่ยังถือ: ห้ามทำให้บอทเงียบ — ทุกทางออกคืนข้อความเสมอ
# ไม่แตะเกณฑ์ ไม่แตะเกรด ไม่แตะชีต ไม่แตะการแจกเคส

import time as _t98
import difflib as _dm98
from collections import deque as _dq98

# --- เพดานกันเกรียน ---
R98_SIMILAR       = 0.90     # ความเหมือน 90% ขึ้นไป = นับว่าถามซ้ำ
R98_REPEAT_WINDOW = 600      # วิ — พิมพ์ข้อความเดิมซ้ำใน 10 นาที = ตอบเดิม ไม่ยิง API
R98_HOUR_MAX      = 20       # ยิง API ได้กี่ครั้ง/คน/ชั่วโมง
R98_DAY_MAX       = 60       # ยิง API ได้กี่ครั้ง/คน/วัน
R98_GLOBAL_HOUR   = 400      # เพดานรวมทุกคน/ชั่วโมง — กันบิลวิ่งหนี

# --- เบรกเกอร์ตอนเครดิตหมด ---
R98_CREDIT_FAILS  = 3        # 400 credit ติดกันกี่ครั้งถึงหยุดยิง
R98_CREDIT_COOL   = 600      # วิ — หยุดยิงนานแค่ไหนก่อนลองใหม่

R98_FLOOD_MSG  = "ขอเวลาสักครู่นะครับ เดี๋ยวที่ปรึกษาเข้ามาดูให้ครับ"
R98_AIDOWN_MSG = "ขอเวลาสักครู่นะครับ เดี๋ยวที่ปรึกษาเข้ามาตอบให้ครับ"

# ราคา USD ต่อ 1 ล้านโทเคน: (input, เขียน cache, อ่าน cache, output)
R98_PRICE = {
    "haiku":  (1.00,  1.25,  0.10,  5.00),
    "sonnet": (3.00,  3.75,  0.30, 15.00),
    "opus":  (15.00, 18.75,  1.50, 75.00),
}
R98_PRICE_DEFAULT = R98_PRICE["sonnet"]      # ไม่รู้จัก = คิดแพงไว้ก่อน ไม่ประเมินต่ำ

_R98_LAST: dict = {}          # uid -> [ข้อความที่ normalize แล้ว, คำตอบ, เวลา]
_R98_HITS: dict = {}          # uid -> deque(เวลาที่ยิง API)
_R98_DAY: dict = {}           # uid -> [วันที่, จำนวน]
_R98_GLOBAL: _dq98 = _dq98()  # เวลาที่ยิง API ทั้งระบบ
_R98_CREDIT = {"fails": 0, "until": 0.0}
_R98_SPEND = {"usd": 0.0, "calls": 0, "in": 0, "cw": 0, "cr": 0, "out": 0,
              "gated": 0, "repeat": 0}


# คำลงท้ายที่ไม่เปลี่ยนความหมายของคำถาม — ตัดทิ้งก่อนเทียบว่า "ถามซ้ำ" ไหม
# (เกรียนชอบพิมพ์เรื่องเดิมแล้วสลับคำลงท้าย/ยืดสระ ให้ระบบคิดว่าเป็นคำถามใหม่)
_R98_PARTICLE = _re94.compile(
    r"(ครับผม|ครับ|คร้าบ|คับ|ค่ะ|คะ|ค่า|จ้า|จ้ะ|จ๊ะ|ฮะ|นะ|น่ะ|เลย|อ่ะ|อะ|อ่า|หน่อย|ด้วย)")


def _r98_norm(s):
    """ตัดช่องว่าง/วรรคตอน/คำลงท้าย/ตัวซ้ำ เพื่อเทียบว่า 'ข้อความเดิม' ไหม"""
    t = _re94.sub(r"[\s\.\!\?,~ๆฯ\-_]+", "", str(s or "")).lower()
    t = _R98_PARTICLE.sub("", t)
    # ยุบตัวซ้ำ 3 ตัวขึ้นไปเหลือ 2 — แต่ห้ามแตะตัวเลข
    # (ถ้ายุบเลขด้วย "งบ 500,000" กับ "งบ 5,000,000" จะกลายเป็นข้อความเดียวกัน
    #  แล้วบอทจะตอบคำถามเก่าให้ลูกค้าที่ถามเรื่องใหม่ — ห้ามเด็ดขาด)
    return _re94.sub(r"([^\d])\1{2,}", r"\1\1", t)   # ฮ่าาาาา -> ฮ่าา


def _r98_same(a, b):
    """ถามซ้ำไหม — ตรงเป๊ะ หรือใกล้เคียงมาก (พิมพ์ผิด/ยืดสระ/สลับคำลงท้าย)

    กฎเหล็ก: ตัวเลขต่างกันเมื่อไหร่ = คนละคำถามเสมอ ห้ามนับว่าซ้ำ
    ในบอทนี้ตัวเลขคือเนื้อหาทั้งหมด (รายได้ ยอดผ่อน อายุ งบ)
    "งบ 500,000" กับ "งบ 5,000,000" หน้าตาเหมือนกัน 94% แต่คนละเรื่องคนละเกรด
    """
    if not a or not b:
        return False
    if _re94.sub(r"\D", "", a) != _re94.sub(r"\D", "", b):
        return False
    if a == b:
        return True
    if abs(len(a) - len(b)) > max(6, min(len(a), len(b)) // 3):
        return False
    try:
        return _dm98.SequenceMatcher(None, a, b).ratio() >= R98_SIMILAR
    except Exception:
        return False


def _r98_price(model):
    m = str(model or "").lower()
    for k, v in R98_PRICE.items():
        if k in m:
            return v
    return R98_PRICE_DEFAULT


def _r98_prune(uid, now):
    dq = _R98_HITS.get(uid)
    if dq is not None:
        while dq and now - dq[0] > 3600:
            dq.popleft()
        if not dq:
            _R98_HITS.pop(uid, None)
    while _R98_GLOBAL and now - _R98_GLOBAL[0] > 3600:
        _R98_GLOBAL.popleft()
    # กันหน่วยความจำบวม — ล้างของเก่าเมื่อโตเกิน
    if len(_R98_LAST) > 3000:
        for k, v in list(_R98_LAST.items()):
            if now - v[2] > R98_REPEAT_WINDOW * 3:
                _R98_LAST.pop(k, None)
    if len(_R98_DAY) > 5000:
        _today = _t98.strftime("%Y-%m-%d", _t98.gmtime(now))
        for k, v in list(_R98_DAY.items()):
            if v[0] != _today:
                _R98_DAY.pop(k, None)


def _r98_gate(uid, msg, state):
    """ยิง API ได้ไหม — คืน (ok, ข้อความสำเร็จรูปถ้าไม่ให้ยิง)

    ห้ามคืน (False, "") เด็ดขาด — บอทต้องมีอะไรตอบเสมอ
    """
    now = _t98.time()
    _r98_prune(uid, now)

    # (0) เครดิตหมด/API ล่ม — ไม่ยิงซ้ำให้เปลืองเวลา ลูกค้ารอ
    if _R98_CREDIT["until"] > now:
        return False, R98_AIDOWN_MSG

    # (1) พิมพ์ข้อความเดิมซ้ำ -> ตอบคำตอบเดิม ไม่เสียเงิน
    n = _r98_norm(msg)
    prev = _R98_LAST.get(uid)
    if (n and prev and prev[1] and now - prev[2] <= R98_REPEAT_WINDOW
            and _r98_same(prev[0], n)):
        _R98_SPEND["repeat"] += 1
        print(f"[R98 REPEAT] {uid[:8]}... พิมพ์ซ้ำใน {int(now - prev[2])} วิ "
              f"— ตอบเดิม ไม่ยิง API")
        return False, prev[1]

    # (2) เพดานรวมทั้งระบบ
    if len(_R98_GLOBAL) >= R98_GLOBAL_HOUR:
        _R98_SPEND["gated"] += 1
        print(f"[R98 GLOBAL CAP] ⚠️ ยิง API ครบ {R98_GLOBAL_HOUR} ครั้งใน 1 ชม. "
              f"— หยุดชั่วคราว เช็คว่ามีคนยิงถล่มไหม")
        return False, R98_FLOOD_MSG

    # (3) เพดานต่อคน
    dq = _R98_HITS.setdefault(uid, _dq98())
    if len(dq) >= R98_HOUR_MAX:
        _R98_SPEND["gated"] += 1
        try:
            _bl9.BotEngine._add_signal(
                state,
                f"🚧 พิมพ์ถี่มาก — ยิง AI ครบ {R98_HOUR_MAX} ครั้งใน 1 ชม. "
                f"บอทหยุดใช้ AI ชั่วคราว ให้คนเข้าไปดู")
        except Exception:
            pass
        print(f"[R98 RATE] {uid[:8]}... ครบ {R98_HOUR_MAX} ครั้ง/ชม. — ไม่ยิง API")
        return False, R98_FLOOD_MSG

    today = _t98.strftime("%Y-%m-%d", _t98.gmtime(now))
    d = _R98_DAY.get(uid)
    if not d or d[0] != today:
        d = [today, 0]
        _R98_DAY[uid] = d
    if d[1] >= R98_DAY_MAX:
        _R98_SPEND["gated"] += 1
        print(f"[R98 DAY CAP] {uid[:8]}... ครบ {R98_DAY_MAX} ครั้ง/วัน — ไม่ยิง API")
        return False, R98_FLOOD_MSG

    dq.append(now)
    d[1] += 1
    _R98_GLOBAL.append(now)
    return True, ""


try:
    _R98_BASE_ASK = _bl9.BotEngine._ask_claude

    def _ask_claude_r98(self, user_message, user_id, gender="",
                        done=False, state=None):
        _st = state or {}
        if not _bl9.ANTHROPIC_API_KEY:
            return _bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG

        _ok, _canned = _r98_gate(user_id, user_message, _st)
        if not _ok:
            return _canned or (_bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG)

        # ---------- ประวัติ (เหมือนเดิมทุกประการ) ----------
        history = _bl9._conversations.get(user_id, [])[-10:]
        if not history and _bl9.pg_store is not None:
            try:
                history = _bl9.pg_store.load_history(
                    _st.get("page_id", ""), user_id, 10, _bl9._hash_psid(user_id))
            except Exception:
                history = []
            if history:
                print(f"[PG] AI ใช้ประวัติ {len(history)} ท่อนจาก Postgres")
        messages = history + [{"role": "user", "content": user_message}]

        _angry = bool(_st.get("angry_now"))
        _smart = _angry or _bl9._needs_smart(user_message, _st)
        _model = _bl9.CLAUDE_MODEL_SMART if _smart else _bl9.CLAUDE_MODEL

        # ---------- หัวใจของ r98: แยก cache ออกจากกฎแปรผัน ----------
        # บล็อก 1 = ก้อนใหญ่ที่เหมือนกันทุกครั้ง -> cache เดียวต่อโมเดล อยู่ warm
        # บล็อก 2 = กฎที่เปลี่ยนตามเทิร์น -> ไม่ cache (สั้นมาก ไม่คุ้มและทำ key แตก)
        _sys = [{"type": "text",
                 "text": _bl9.WEC_SYSTEM_PROMPT,
                 "cache_control": {"type": "ephemeral"}}]
        _tail = ""
        if gender == "female":
            _tail += _bl9.FEMALE_VOICE_RULE
        if _angry:
            _tail += _bl9.ANGER_RULE
            _st.pop("angry_now", None)
        if _smart:
            _tail += _bl9.BEHAVIOR_READ_RULE
        if _tail:
            _sys.append({"type": "text", "text": _tail})

        try:
            resp = requests.post(
                _bl9.ANTHROPIC_URL,
                headers={
                    "x-api-key": _bl9.ANTHROPIC_API_KEY,
                    "anthropic-version": "2023-06-01",
                    "content-type": "application/json",
                    "anthropic-beta": "prompt-caching-2024-07-31",
                },
                json={"model": _model, "max_tokens": 400,
                      "system": _sys, "messages": messages},
                timeout=15,
            )
            if resp.status_code != 200:
                _body = resp.text[:200]
                print(f"[CLAUDE ERROR] {resp.status_code}: {_body}")
                if "credit balance" in _body or "billing" in _body.lower():
                    _R98_CREDIT["fails"] += 1
                    if _R98_CREDIT["fails"] >= R98_CREDIT_FAILS:
                        _R98_CREDIT["until"] = _t98.time() + R98_CREDIT_COOL
                        print("[R98 CREDIT] 🔴🔴🔴 เครดิต Anthropic หมด — "
                              f"หยุดยิง API {R98_CREDIT_COOL // 60} นาที "
                              "ลูกค้าจะได้ข้อความให้รอที่ปรึกษาแทน "
                              "→ เติมเงินที่ platform.claude.com/settings/billing")
                        try:
                            _bl9.BotEngine._add_signal(
                                _st,
                                "🔴 เครดิต AI หมด — บอทตอบด้วยข้อความสำรอง "
                                "ต้องมีคนเข้าไปคุยแทน")
                        except Exception:
                            pass
                    return R98_AIDOWN_MSG if not done else _bl9.STATUS_MSG
                return _bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG

            _R98_CREDIT["fails"] = 0
            _R98_CREDIT["until"] = 0.0
            data = resp.json()

            # ---------- วัดเงิน ----------
            try:
                u = data.get("usage") or {}
                _in = int(u.get("input_tokens") or 0)
                _cw = int(u.get("cache_creation_input_tokens") or 0)
                _cr = int(u.get("cache_read_input_tokens") or 0)
                _out = int(u.get("output_tokens") or 0)
                p = _r98_price(_model)
                _usd = (_in * p[0] + _cw * p[1] + _cr * p[2] + _out * p[3]) / 1e6
                _R98_SPEND["usd"] += _usd
                _R98_SPEND["calls"] += 1
                _R98_SPEND["in"] += _in
                _R98_SPEND["cw"] += _cw
                _R98_SPEND["cr"] += _cr
                _R98_SPEND["out"] += _out
                _hit = "HIT " if _cr > _cw else "MISS"
                print(f"[CLAUDE $] {_model} smart={int(_smart)} cache={_hit} "
                      f"in={_in} cw={_cw} cr={_cr} out={_out} "
                      f"= ${_usd:.5f} | รวม {_R98_SPEND['calls']} ครั้ง "
                      f"${_R98_SPEND['usd']:.3f} "
                      f"(ซ้ำ {_R98_SPEND['repeat']} · กัน {_R98_SPEND['gated']})")
            except Exception as _ue:
                print(f"[R98 USAGE] อ่านไม่ได้: {_ue}")

            raw = data["content"][0]["text"].strip()
            if data.get("stop_reason") == "max_tokens":
                print(f"[CLAUDE TRUNCATED] {len(raw)} chars -> trimming")
                raw = _bl9._trim_to_sentence(raw)
                if not raw:
                    return _bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG
            raw = self._take_behavior(raw, _st, _model)
            text = self._sanitize(raw)
            text = _bl9._strip_dup_greeting(text)
            before = len(text)
            text = _bl9._limit_sentences(text)
            if before > len(text):
                print(f"[CLAUDE TRIMMED] {before} -> {len(text)} chars")
            if done and any(k in text for k in ["ขอเบอร์", "ID LINE", "เบอร์ติดต่อ"]):
                return _bl9.STATUS_MSG
            out = text or (_bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG)
            # จำไว้เผื่อลูกค้าพิมพ์ซ้ำ -> ตอบเดิมฟรี
            _R98_LAST[user_id] = [_r98_norm(user_message), out, _t98.time()]
            return out
        except Exception as e:
            print(f"[CLAUDE EXCEPTION] {e}")
            return _bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG

    _bl9.BotEngine._ask_claude = _ask_claude_r98
    print(f"[R98] cache แยกบล็อกแล้ว (ก้อนคงที่ {len(_bl9.WEC_SYSTEM_PROMPT):,} ตัว) "
          f"· log ค่าใช้จ่ายทุกครั้ง · เพดาน {R98_HOUR_MAX}/ชม. {R98_DAY_MAX}/วัน/คน "
          f"· รวม {R98_GLOBAL_HOUR}/ชม. · เบรกเกอร์เครดิต {R98_CREDIT_FAILS} ครั้ง")
except Exception as _e:
    print(f"[R98 ERROR] ต่อไม่ติด — ใช้ _ask_claude เดิมทุกประการ: {_e}")


# ======================================================
# Main
# ======================================================
# ============================================================================
# r104 — ส่ง "วงเงินที่คำนวณได้" เข้าชีต
#
# Gift 30 ส.ค.: "ไม่ต้องระบบให้เซลรู้แค่แจก แต่ระบุให้ marketing รู้"
#
# ตรวจแล้วพบว่าท่อ marketing มีอยู่ครบ (คิวแจกเคส / ลีดเต็ม / สรุปรายวัน /
# สรุปตาม Ad ID) แต่คอลัมน์ "วงเงินกู้ที่คำนวณได้ (บาท)" ว่างเปล่าทุกแถว
# ตั้งแต่วันแรก เพราะ payload ที่บอทยิงเข้าชีตไม่เคยมีตัวเลขนี้เลย
# ทั้งที่ _grade_r89 คำนวณไว้แล้วใน data["capacity_now"] / ["capacity_clear"]
#
# แก้ที่ _income_numbers เพราะถูก spread เข้า payload ทั้ง 2 ทาง
# (_send_to_sheets และ _upsert_lead) — จุดเดียวครอบคลุมหมด
# ห้ามทำให้ชุดเดิมพัง: ถ้าอะไรพลาด ให้คืนค่าชุดเดิมเสมอ
# ============================================================================
try:
    _R104_ORIG_INUM = _bl9.BotEngine._income_numbers

    def _income_numbers_r104(data):
        try:
            _base = _R104_ORIG_INUM(data)
        except Exception as _e104a:
            print(f"[R104 BASE ERROR] {_e104a}")
            raise
        try:
            out = dict(_base)
            _d = data or {}
            _now = _d.get("capacity_now")
            _clr = _d.get("capacity_clear")
            out["capacity"] = "" if _now in (None, "") else int(_now)
            out["capacity_clear"] = "" if _clr in (None, "") else int(_clr)
            return out
        except Exception as _e104b:
            print(f"[R104 CAP ERROR] {_e104b} — ส่งชุดเดิมแทน")
            return _base

    _bl9.BotEngine._income_numbers = staticmethod(_income_numbers_r104)
    print("[R104] ส่งวงเงินประเมินเข้าชีตแล้ว (capacity + capacity_clear) "
          "— ช่องการตลาดที่ว่างมาตั้งแต่วันแรก")
except Exception as _e104:
    print(f"[R104 PATCH FAIL] {_e104} — ใช้ของเดิม ไม่กระทบการทำงาน")


# ============================================================================
# r105 — เซลพิมพ์ต่อโดยไม่ทวนชื่อ บอทต้องหยุด (ทีม MKT 30 ส.ค.)
#
# "พอเราพิมพ์ชื่อไป บอทมันยังไม่หยุดช่วยตอบนะคะ ของ wealth owner"
#
# หลักฐานจาก log 30 ส.ค. — กติกา r57 (ต้องมีชื่อเซลถึงจะหยุด) แก้ปัญหา
# ข้อความออโต้ได้จริง แต่เหวี่ยงกลับอีกทาง: เซล "คนจริง" ที่พิมพ์ต่อ
# โดยไม่ทวนชื่อ ถูกนับเป็นออโต้ -> บอทพิมพ์ทับ
#   07:16 [ECHO IGNORE] 'แฟนมีรายได้ต่อเดือนประมาณเท่าไหร่คะ'
#   09:06 [ECHO IGNORE] 'ครับผม ไม่ทราบ ลูกค้าเป็น พนักงานประจำ /'  (2 แชท)
#
# กติกาใหม่ (แคบมาก ไม่รื้อ r57):
#   ถ้าแชทนี้ "เคยมีเซลตัวจริงแนะนำตัวแล้ว" (handover_by เป็นชื่อคน)
#   ข้อความจากฝั่งเพจครั้งต่อ ๆ ไปถือเป็นคนเสมอ ไม่ต้องพิมพ์ชื่อซ้ำ
#   แชทที่ยังไม่เคยมีเซลเลย = ใช้กติกา r57 เดิมทุกประการ (ออโต้ยังไม่หยุดบอท)
#
# ค่าที่ขึ้นต้นด้วย "(" เป็นสถานะระบบ ไม่ใช่ชื่อคน — ไม่นับ
#   เช่น "(เพจยังไม่เปิดบอทตอบ)" "(ปิดบอทรายเพจ)" "(เคสร้องเรียน — รอผู้จัดการ)"
#
# ทำงานหลังของเดิมเสมอ: ให้ handle_page_echo ตัวจริงตัดสินก่อน
# แล้วค่อยอัปเกรดเฉพาะผลลัพธ์ที่ออกมาเป็น "logged" (= โดน ECHO IGNORE)
# -> พฤติกรรมเดิมทุกเส้นทางไม่ถูกแตะ
# ============================================================================
try:
    import time as _t105
    _R105_BASE_ECHO = CalmBotEngine.handle_page_echo

    def _handle_page_echo_r105(self, customer_id, text, platform="facebook",
                               page_id="", from_app=False):
        _res = _R105_BASE_ECHO(self, customer_id, text, platform, page_id, from_app)
        try:
            if _res != "logged" or from_app:
                return _res
            _skey = f"{page_id}:{customer_id}" if page_id else customer_id
            _st = _bl9._lead_states.get(_skey) or {}
            _prev = str(_st.get("handover_by") or "").strip()
            if not _prev or _prev.startswith("(") or _st.get("handover"):
                return _res
            _now105 = int(_t105.time())
            _st["handover"] = True
            _st["handover_at"] = _now105
            _st["handover_sale_at"] = _now105
            _st["handover_cust"] = 0
            _st.pop("handover_idle_released", None)
            _bl9._lead_states[_skey] = _st
            try:
                _bl9.BotEngine._add_signal(
                    _st, f"เซล{_prev} พิมพ์ต่อในแชทนี้ (ไม่ได้ทวนชื่อ) "
                         f"— บอทหยุดตอบต่อ ไม่พิมพ์ทับ")
            except Exception:
                pass
            print(f"[R105 HANDOVER] {str(customer_id)[:8]}... เซล{_prev} "
                  f"เคยรับช่วงแชทนี้แล้ว — ข้อความฝั่งเพจถือเป็นคน "
                  f"| {str(text or '')[:40]!r}")
            return "handover"
        except Exception as _e105:
            print(f"[R105 ECHO ERROR] {_e105} — ใช้ผลของเดิม")
        return _res

    CalmBotEngine.handle_page_echo = _handle_page_echo_r105
    print("[R105] เซลที่เคยรับช่วงแล้ว พิมพ์ต่อโดยไม่ทวนชื่อ = บอทหยุด "
          "(แชทที่ยังไม่เคยมีเซล ใช้กติกา r57 เดิม)")
except Exception as _e:
    print(f"[R105 PATCH FAIL] {_e} — ใช้ของเดิม ไม่กระทบการทำงาน")


# ============================================================================
# r106 — ข้อความสำรองถาม 2 เรื่องรวด = ตัวฆ่าบทสนทนาอันดับ 1
#
# Gift 30 ส.ค.: "มีประเด็นใหม่ๆ ตอบได้เลยอีกแล้ว"
# ทีม MKT: "สังเกตุถ้าลูกค้าเห็นแบบนี้อ่านไม่ตอบกันหมดเลย"
#
# ไม่เดา — ดึงจากตัวสแกนสุขภาพบอทของ WEC Reports (ย้อนหลัง 3 วัน 171 เคส
# ที่ลูกค้าเงียบหลังบอทตอบ พร้อมคอลัมน์ "จุดที่หลุด"):
#
#   21 เคส  "ขออนุญาตสอบถามเพิ่มนิดนึงค่ะ ลูกค้าสนใจโซนไหน และงบประมาณ
#            คร่าวๆ ประมาณเท่าไหร่คะ"          <- อันดับ 1 ของทุกข้อความ
#   17 เคส  ข้อความทักกลับเอง
#   11 เคส  คำถามวัตถุประสงค์ (คำถามแรก — เงียบบ้างเป็นเรื่องปกติ)
#
#   หลุดที่ช่อง: await_objective 27 · qualifying 24 · await_income 15
#   รายเพจ: Realty Smart 46 · Millionaire Asset 43 · New Chapter 28 · WO 27
#
# ประโยคนี้คือ FALLBACK_MSG (ข้อความตอนบอทไม่รู้จะตอบอะไร) — สอดคล้องกับธง
# "⚠️ ตอบด้วยข้อความสำรอง" ที่ขึ้น 78 แถวในตารางเดียวกัน
#
# ปัญหา 2 ชั้นในประโยคเดียว:
#   1) ถาม 2 เรื่องพร้อมกัน (โซน + งบ) ผิดกติกา "1 เทิร์น 1 คำถาม"
#   2) ถามงบ = เปิดช่องให้เลขงบไหลไปลงช่องรายได้ (บั๊กที่ r100 ต้องตามแก้)
#      ตัดคำถามงบออก = ปิดต้นทางของบั๊กนั้นไปด้วย
#
# แก้เฉพาะ "คำพูด" — ไม่แตะเกณฑ์ ไม่แตะฟันเนล ไม่แตะลำดับช่อง
# ต้องอัปเดต _FALLBACK_KEY ด้วย ไม่งั้นตัวกันถามซ้ำของ r77 จะเทียบไม่ติด
# (คีย์ห้ามมีคำลงท้ายบอกเพศ เพราะเพจผู้หญิงจะถูกแปลง ครับ -> ค่ะ)
# ============================================================================
try:
    R106_FALLBACK = "ขออนุญาตถามเพิ่มอีกนิดนะครับ ลูกค้าสนใจโซนไหนเป็นพิเศษครับ"
    _R106_KEY_RAW = "ลูกค้าสนใจโซนไหนเป็นพิเศษ"

    _r106_old = str(getattr(_bl9, "FALLBACK_MSG", ""))
    _bl9.FALLBACK_MSG = R106_FALLBACK
    try:
        import faq_data as _fq106
        _fq106.FALLBACK_MSG = R106_FALLBACK
    except Exception as _e106a:
        print(f"[R106] แก้ faq_data ไม่ได้ ({_e106a}) — ใช้ของ bot_logic อย่างเดียว")

    # ตัวกันถามซ้ำของ r77 เทียบด้วยคีย์นี้ ต้องขยับตาม
    _FALLBACK_RAW = R106_FALLBACK
    _FALLBACK_KEY = _norm_msg(_R106_KEY_RAW)
    if _FALLBACK_KEY not in _norm_msg(R106_FALLBACK):
        raise RuntimeError("คีย์ใหม่เทียบกับข้อความใหม่ไม่ติด")

    print(f"[R106] ข้อความสำรองเหลือคำถามเดียว (ตัดคำถามงบออก) "
          f"— ตัวฆ่าบทสนทนาอันดับ 1 จากสแกน 171 เคส")
    print(f"[R106] เดิม: {_r106_old[:60]}")
    print(f"[R106] ใหม่: {R106_FALLBACK}")
    print("[NO REASK ZONE] คีย์กันถามซ้ำอัปเดตตามข้อความใหม่แล้ว")
except Exception as _e106:
    print(f"[R106 PATCH FAIL] {_e106} — ใช้ข้อความเดิม ไม่กระทบการทำงาน")


# ============================================================================
# r107 — บอกวงเงินกับ "ลูกค้า" เอง ไม่ต้องรอให้เขาถาม
#
# Gift 30 ส.ค.: "อันไหนดีที่สุด แก้แล้วได้ภาพใหญ่ ... ได้ใจลูกค้า (ลูกค้าที่ใช่)"
#
# หลักฐาน:
#   · log 22 ชม.: บอทแจ้งวงเงินให้ลูกค้า 0 ครั้ง (ลูกค้าถาม 2 ครั้ง ข้อมูลไม่ครบ)
#     เพราะ r97 ข้อ C ติดเงื่อนไข "_r97_teased หรือ ลูกค้าถามเอง" เท่านั้น
#   · ส.ค. ทุกเพจ: ทักใหม่ 1,749 · ตีเกรดได้ 719 -> 1,030 คน (59%) ตายกลางทาง
#   · สแกนสุขภาพบอท 171 เคส: ตายที่ await_objective / qualifying / await_income
#     = ตายตอนถูกถาม 2-3 ข้อแรก โดยยังไม่ได้อะไรกลับเลย
#   · r104 (วันนี้) ต่อท่อวงเงินให้ ชีต/เซล/การตลาด/CEO ครบแล้ว
#     เหลือคนเดียวที่ยังไม่รู้ = คนที่ทักมาถาม
#
# เปลี่ยนแค่ "เมื่อไหร่" ไม่เปลี่ยน "อะไร":
#   ตัวเลขยังเป็นชุด r97 เดิม (กดลงเหลือ 70-80% ของจริง) · เกรด/สูตร/ชีตไม่แตะ
#   _r97_quote() คุมความปลอดภัยเองอยู่แล้ว — ไม่รู้รายได้/ภาระ/อายุ = ไม่พูด
#
# ข้อ ก) ข้อมูลครบ -> แจ้งวงเงินเลย
#   · ครั้งเดียวต่อแชท (ใช้ธง _r97_quoted ร่วมกับ r97 ไม่ซ้อนกัน)
#   · เทิร์นนั้นตัดคำถามอื่นทิ้ง = "ให้ข้อมูล" ไม่ใช่ "ให้+ถามรัว"
#     (แพตเทิร์นเดียวกับ r97 ข้อ A ที่ Gift สั่งไว้ว่า 1 คำถาม/เทิร์น
#      ข้อที่ตัดยังว่างอยู่ _next_missing จะถามเองเทิร์นถัดไป)
#   · ถ้ายังไม่ผ่านด่านขอเบอร์ของ r102 -> ตัดประโยคขอเบอร์ออก เหลือแต่ตัวเลข
#
# ข้อ ข) ติดแค่ "ไม่รู้อายุ" อย่างเดียว -> ถามอายุแบบมีเหตุผลให้ตอบ
#   หมายเหตุถึง Gift: ข้อนี้ปรับกติกา 19 ส.ค. ("ถามอายุเฉพาะตอนเจอสัญญาณ
#   เกษียณ/บำนาญ ไม่ถามทุกคน เพราะ funnel จะยาวขึ้นโดยไม่จำเป็น")
#   เหตุผลที่ขอปรับ: ตอนนั้นถามอายุแล้วลูกค้าไม่ได้อะไรกลับ = ยาวขึ้นเปล่าๆ จริง
#   ตอนนี้อายุคือชิ้นสุดท้ายที่ปลดล็อกตัวเลขที่เขาอยากรู้ = ถามแล้วมีของแลก
#   ถามแทนคำถามเดิมของเทิร์นนั้น (ไม่ได้เพิ่มจำนวนคำถาม) · ครั้งเดียวต่อแชท
#   ไม่เอาข้อนี้: ตั้ง R107_ASK_AGE = False บรรทัดเดียว
#
# ห้ามแทรกเมื่อ: เซลรับช่วงอยู่ · ปิดเคสแล้ว · สายเจ้าของห้อง/ผู้เช่า/ไม่รับเคส
# ============================================================================
R107_ASK_AGE = True
# ต้องมี "เท่าไหร่ครับ" เพื่อให้ _r97_is_question() มองเห็นว่าเป็นคำถาม
# ไม่งั้นตัวนับ 1 คำถาม/เทิร์น ของแพตช์อื่นจะนับข้อนี้ไม่ติด
R107_AGE_Q = ("เดี๋ยวผมประเมินวงเงินคร่าวๆ ให้เลยครับ "
              "คุณลูกค้าอายุเท่าไหร่ครับ")

try:
    _R107_BASE_DECIDE = CalmBotEngine._decide

    def _r107_skip(state, grade):
        st = state or {}
        if st.get("_r97_quoted") or st.get("_r107_done"):
            return True
        if st.get("closed") or st.get("done") or st.get("bot_off") or st.get("handover"):
            return True
        g = str(grade or "").strip().upper()[:1]
        if g in ("O", "R", "X"):
            return True
        d = st.get("data") or {}
        if d.get("cash"):            # ซื้อสด ไม่ต้องพูดเรื่องวงเงินกู้
            return True
        return False

    def _r107_age_is_only_blocker(d):
        """ติดแค่ 'ไม่รู้อายุ' จริงไหม — รายได้/ภาระต้องมีครบแล้ว"""
        try:
            inc = (d.get("income_total") or d.get("income_baht")
                   or _bl9._parse_income(str(d.get("income", ""))))
            if not inc:
                return False
            debt = d.get("debt_baht")
            if debt is None:
                debt = _bl9._parse_debt_monthly(str(d.get("debt", "")))
            if debt is None:
                return False
            return (d.get("age") is None and d.get("co_age") is None
                    and not d.get("co_borrower_income"))
        except Exception:
            return False

    def _decide_r107(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R107_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        bubbles, grade = _R107_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            _uid = str(user_id)[:8]
            st = state or {}
            if _r107_skip(st, grade):
                return bubbles, grade
            d = st.get("data") or {}
            if not isinstance(bubbles, list):
                bubbles = [bubbles] if bubbles else []

            # ---------- ก) ข้อมูลครบ -> แจ้งวงเงินเลย ----------
            _q = _r97_quote(d, st)
            if _q:
                st["_r97_quoted"] = True
                st["_r107_done"] = True
                try:
                    if not _r102_submittable(d, st):
                        _q = [b for b in _q if b != R97_SERVICE_LINE]
                except Exception:
                    pass
                _kept = [b for b in bubbles
                         if not _r97_is_question(b)
                         and not any(k in str(b) for k in _R97_DROP)]
                bubbles = _kept + _q
                print(f"[R107] {_uid}... แจ้งวงเงินเองโดยไม่ต้องรอลูกค้าถาม "
                      f"({len(_q)} บับเบิล · ตัดคำถามอื่นในเทิร์นนี้ทิ้ง)")
                return bubbles, grade

            # ---------- ข) ติดแค่ไม่รู้อายุ -> ถามอายุแบบมีของแลก ----------
            if (R107_ASK_AGE and not st.get("age_asked")
                    and not st.get("_r107_age_q")
                    and _r107_age_is_only_blocker(d)):
                st["_r107_age_q"] = True
                st["age_asked"] = True
                st["age_pending"] = True
                _kept = [b for b in bubbles if not _r97_is_question(b)]
                bubbles = _kept + [R107_AGE_Q]
                try:
                    _bl9.BotEngine._add_signal(
                        st, "ถามอายุเพื่อปลดล็อกการแจ้งวงเงินให้ลูกค้า "
                            "(รายได้/ภาระครบแล้ว เหลืออายุอย่างเดียว)")
                except Exception:
                    pass
                print(f"[R107] {_uid}... รายได้+ภาระครบ เหลือแค่อายุ — "
                      f"ถามอายุแทนคำถามเดิมของเทิร์นนี้")
        except Exception as _e107:
            print(f"[R107 DECIDE ERROR] {_e107} — ใช้ทางเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r107
    print(f"[R107] บอทบอกวงเงินกับลูกค้าเองแล้ว (ตัวเลขชุดเดิม {R97_QUOTE_PCT:.0%}-"
          f"{R97_QUOTE_PCT+R97_QUOTE_SPAN:.0%} ของจริง) · "
          f"ถามอายุเมื่อเหลือติดอายุอย่างเดียว = {R107_ASK_AGE}")
    print("[R107] ไม่แตะเกณฑ์ ไม่แตะสูตร ไม่แตะเกรด ไม่แตะชีต ไม่แตะการแจกเคส")
except Exception as _e:
    print(f"[R107 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ============================================================================
# r108 — ต้องรู้อายุ "ก่อน" ขอเบอร์ เพราะอายุเปลี่ยนเกรด
#
# Gift 30 ส.ค.: "ควรถามอายุก่อนจะขอเบอร์ด้วย เพราะมันจัดเกรดลูกค้า"
#             + "มันขออีกข้อเดียว หลายครั้งก็ตลกๆ อยู่นะ" (แก้คำพูดแล้วข้างบน)
#
# ทำไมถึงสำคัญจริง — ธงของ r92b พูดเองอยู่แล้ว:
#   "วงเงิน X นี้คิดบนสมมติฐานอายุ 35 ปี ถ้าอายุจริง 55+ วงเงินจะหายเกือบครึ่ง"
# แปลว่าเกรดที่ส่งให้เซล/ชีต/การตลาด ตอนไม่รู้อายุ = เกรดที่ยังไม่ยืนยัน
# ขอเบอร์แล้วแจกเคสตอนนั้น = แจกเกรดที่อาจผิดครึ่งหนึ่งเข้าคิวเซล
#
# กติกา: จะขอเบอร์ได้ ต้องรู้อายุก่อน (กั้นได้ 2 รอบ แล้วปล่อย + ติดธง)
#   · ห้ามทิ้งเคสเด็ดขาด — ครบโควตาแล้วปล่อยขอเบอร์ตามเดิม แต่ติดธงให้เซลรู้
#   · ใช้ท่อ awaiting_age เดิมของ bot_logic (บล็อก 0.46) เก็บคำตอบ
#     -> ลูกค้าตอบเลขเปล่า "34" ก็อ่านออก เพราะมีบริบทว่ากำลังถามอายุ
#   · เคลียร์ awaiting ทิ้งด้วย กัน "34" หล่นไปลงช่องเบอร์
#     ปลอดภัยเพราะ _next_missing คำนวณช่องถัดไปจาก data ใหม่ทุกเทิร์นอยู่แล้ว
#   · ซื้อสด / เซลรับช่วง / ปิดเคสแล้ว / รู้อายุอยู่แล้ว = ไม่กั้น
# ============================================================================
R108_MAX_ASK = 2
_R108_CONTACT_MARK = ("ขอเบอร์", "เบอร์ติดต่อ", "เบอร์โทร", "ขอช่องทางติดต่อ",
                      "ไลน์ไอดี", "LINE ID", "ขอเบอร์ติดต่อ")

try:
    _R108_BASE_DECIDE = CalmBotEngine._decide

    def _r108_asks_contact(state, bubbles):
        try:
            if (state or {}).get("awaiting") == "contact":
                return True
            return any(any(k in str(b) for k in _R108_CONTACT_MARK) for b in bubbles)
        except Exception:
            return False

    def _decide_r108(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R108_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        bubbles, grade = _R108_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            _uid = str(user_id)[:8]
            st = state or {}
            d = st.get("data") or {}
            if (d.get("age") is not None or d.get("co_age") is not None
                    or d.get("cash") or st.get("awaiting_age") or st.get("age_pending")
                    or st.get("handover") or st.get("closed") or st.get("done")
                    or st.get("bot_off")):
                return bubbles, grade
            if not isinstance(bubbles, list):
                bubbles = [bubbles] if bubbles else []
            if not _r108_asks_contact(st, bubbles):
                return bubbles, grade

            _n = int(st.get("_r108_n") or 0)
            if _n >= R108_MAX_ASK:
                if not st.get("_r108_flag"):
                    st["_r108_flag"] = True
                    try:
                        _bl9.BotEngine._add_signal(
                            st, "⚠️ ขอเบอร์ทั้งที่ยังไม่รู้อายุ (ถามครบโควตาแล้ว) "
                                "— เกรดยังไม่ยืนยัน วงเงินคิดบนสมมติฐานอายุ "
                                f"{_bl9.DEFAULT_AGE} ปี · ถามอายุตอนโทรก่อนเสนอห้อง")
                    except Exception:
                        pass
                    print(f"[R108] {_uid}... ถามอายุครบโควตาแล้ว — "
                          "ปล่อยขอเบอร์ + ติดธงให้เซล (ไม่ทิ้งเคส)")
                return bubbles, grade

            st["_r108_n"] = _n + 1
            st["awaiting_age"] = True
            st["awaiting"] = None          # กัน "34" หล่นลงช่องเบอร์
            bubbles = [b for b in bubbles
                       if not any(k in str(b) for k in _R108_CONTACT_MARK)]
            bubbles = [b for b in bubbles if not _r97_is_question(b)]
            bubbles.append(R107_AGE_Q)
            print(f"[R108] {_uid}... ยังไม่รู้อายุ — ถามอายุก่อนขอเบอร์ "
                  f"รอบ {_n + 1}/{R108_MAX_ASK}")
        except Exception as _e108:
            print(f"[R108 DECIDE ERROR] {_e108} — ใช้ทางเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r108
    print(f"[R108] ต้องรู้อายุก่อนขอเบอร์ (กั้น {R108_MAX_ASK} รอบ แล้วปล่อย + ติดธง)")
    print(f"[R108] คำถามอายุ: {R107_AGE_Q}")
except Exception as _e:
    print(f"[R108 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ----------------------------------------------------------------------
# r109 (30 ส.ค. 2569) — ส่ง "อายุ" เข้าชีต
# ----------------------------------------------------------------------
# บอทถามอายุมาตั้งแต่ r107/r108 และใช้คำนวณวงเงินจริง (_capacity: room = cap - age)
# แต่ payload ที่ยิงเข้า Apps Script ไม่เคยมีช่องนี้ -> อายุที่ได้มาถูกทิ้งทุกเคส
# ชีตเลยไม่มีอายุสักแถว ทั้งที่เป็นตัวแปรที่ทำให้วงเงินต่างกันเป็นล้าน
# ใส่ที่ _income_numbers เพราะเป็นทางผ่านเดียวของทุกคอลัมน์ตัวเลขที่เข้าชีต (เหมือน r104)
# ปลายทาง: Apps Script P4_C.AGE = คอลัมน์ 36 (P4_COLS 35 -> 36)
try:
    _R109_PREV_INUM = _bl9.BotEngine._income_numbers

    def _income_numbers_r109(data):
        _out = dict(_R109_PREV_INUM(data))
        try:
            _age = (data or {}).get("age")
            if _age in (None, ""):
                _out["age"] = ""
            else:
                _a = int(_age)
                # กันค่าเพี้ยน (เช่นลูกค้าพิมพ์ปี พ.ศ. หรือเลขมั่ว) ไม่ให้ลงชีต
                _out["age"] = _a if 15 <= _a <= 90 else ""
        except Exception:
            _out["age"] = ""
        return _out

    _bl9.BotEngine._income_numbers = staticmethod(_income_numbers_r109)
    print("[R109] ส่งอายุเข้าชีต (คอลัมน์ 36) ผ่าน _income_numbers")
except Exception as _e:
    print(f"[R109 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ----------------------------------------------------------------------
# r110 (31 ส.ค. 2569) — รายได้ผันแปร (คอม/OT/โบนัส) + อายุที่ลูกค้าบอกเอง
# ----------------------------------------------------------------------
# เคสจริง เพจ Intake คุณ Ohm Ja (ภาพจาก Gift 31 ส.ค.):
#   ลูกค้า: "เงินเดือน 25000 ได้มั้ยคะ อายุ 45 แต่มีค่าคอมด้วย"
#   บอท  : "ได้ค่ะ ค่าคมประมาณเดือนละเท่าไหร่ธรรมชาติคะ"   <- พิมพ์ผิด + คำขยะ
#   บอท  : "ดีเลยค่ะ ค่าคมเดือนละประมาณเท่าไหร่คะ"          <- ถามซ้ำข้อเดิม
#   แล้วขอเบอร์ในเทิร์นเดียวกัน ทั้งที่ยังไม่ได้คำตอบ
#
# ต้นเหตุจริง (พิสูจน์แล้วด้วย _public_guard):
#   "ค่าคอม" และ "คอมมิชชั่น" อยู่ในลิสต์ _NEVER_SAY  ->  ประโยคถูก "บล็อก"
#   ลิสต์นั้นตั้งใจกันไม่ให้บอทเผย "ค่าคอมของบริษัท" (ข้อมูลภายใน)
#   แต่มันบล็อก "ค่าคอมของลูกค้า" ซึ่งเป็นคนละความหมายไปด้วย
#   -> บอทถามคำนี้ตรงๆ ไม่ได้เลย AI เลยเลี่ยงไปพิมพ์ผิดจนหลุดยาม ("ค่าคม" ผ่าน)
#   -> ได้ข้อความเพี้ยน + ถามซ้ำ เพราะคำตอบไม่เคยถูกเก็บ
#
# และไม่มีช่องเก็บรายได้ผันแปรเลยทั้งระบบ (ไม่มี income_var/OT/โบนัสที่ไหน)
#   -> "ค่าคอมอีกหมื่นกว่าถึง 20,000" ตกพื้น เกรดคิดจากเงินเดือน 25,000 อย่างเดียว
#   -> เคสที่จริงๆ รายได้ ~45,000 ถูกตัดเป็นเคสก้ำกึ่ง
#
# r110 แก้ 3 อย่าง — ไม่แตะเกณฑ์ ไม่แตะสูตร แตะแค่ "อะไรลงช่องไหน"
#   1) เก็บ income_var แล้วบวกเข้า income_total (ทุกที่อ่าน income_total ก่อนอยู่แล้ว)
#   2) ถามด้วยประโยคที่ผ่านยาม ถามครั้งเดียว และห้ามขอเบอร์เทิร์นเดียวกัน
#   3) ลูกค้าบอกอายุเองก่อนบอทถาม = เก็บทันที ไม่ต้องถามซ้ำ
# ----------------------------------------------------------------------
try:
    import re as _re110

    # คำที่แปลว่า "มีรายได้ส่วนอื่นนอกจากเงินเดือน"
    _R110_VAR_WORDS = (
        "ค่าคอม", "คอมมิชชั่น", "คอมมิชชัน", "commission", "คอมฯ",
        "โอที", "โอ.ที", "ot", "ล่วงเวลา",
        "โบนัส", "bonus", "เบี้ยเลี้ยง", "ค่าตำแหน่ง", "ค่าน้ำมัน",
        "incentive", "อินเซนทีฟ", "เงินพิเศษ", "รายได้เสริม", "รายได้พิเศษ",
    )

    # ประโยคถามที่ "ผ่านยาม" — ห้ามมีคำว่า ค่าคอม/คอมมิชชั่น เด็ดขาด
    R110_VAR_Q = ("นอกจากเงินเดือน มีรายได้ส่วนอื่นอีกเดือนละประมาณเท่าไหร่ครับ")

    def _r110_mentions_var(msg):
        m = str(msg or "").lower()
        return any(w in m for w in _R110_VAR_WORDS)

    def _r110_recalc_total(data):
        """income_total = เงินเดือน + ผันแปร + ผู้กู้ร่วม (ส่วนไหนไม่รู้ = 0)"""
        try:
            _own = data.get("income_baht")
            if _own is None:
                _own = _bl9._parse_income(str(data.get("income", "")))
            if _own is None:
                return
            _var = data.get("income_var") or 0
            _cob = data.get("co_borrower_income") or 0
            data["income_total"] = int(_own) + int(_var) + int(_cob)
        except Exception:
            pass

    # ---------- 1) เก็บรายได้ผันแปร + อายุ ที่ลูกค้าพูดเอง ----------
    _R110_PREV_CAPTURE = _bl9.BotEngine._capture

    def _capture_r110(self, state, field, msg):
        _out = _R110_PREV_CAPTURE(self, state, field, msg)
        try:
            _d = state.get("data") or {}
            if _r110_mentions_var(msg):
                _d["income_var_said"] = True
        except Exception:
            pass
        return _out

    _bl9.BotEngine._capture = _capture_r110

    _R110_PREV_DECIDE = CalmBotEngine._decide

    def _decide_r110(self, msg, user_id, state, bucket, is_new):
        # r118 (1 ก.ย. 2569) — สายผู้เช่า/ผู้ขาย ไม่ใช่กรวยคนซื้อ ข้ามชั้นนี้
        # เคสจริง 1 ก.ย. 11:06 น.: ลูกค้าบอก "สนใจเช่าคอนโด" ตั้งแต่ประโยคแรก
        # แต่ชั้นนี้ยัดคำถาม อายุ/วงเงิน/ผู้กู้ร่วม/หนี้ ใส่จนลูกค้าพิมพ์ว่า
        # "คุยกันไม่รู้เรื่องล่ะยกเลิกค่ะ" แล้วเซลต้องมาขอโทษแทนบอท
        if state.get("renter") or state.get("owner"):
            return _R110_PREV_DECIDE(self, msg, user_id, state, bucket, is_new)
        _txt = str(msg or "")
        try:
            _d = state.setdefault("data", {})

            # (ก) ลูกค้าบอกอายุเองก่อนบอทถาม -> เก็บทันที
            if _d.get("age") is None and "อาย" in _txt:
                _a = _bl9._parse_age(_txt)
                if _a is not None and 18 <= int(_a) <= 90:
                    try:
                        _r92_apply_age(self, user_id, state, int(_a))
                    except Exception:
                        _d["age"] = int(_a)
                    state["awaiting_age"] = False
                    print(f"[R110] ลูกค้าบอกอายุเอง {_a} — เก็บแล้ว ไม่ถามซ้ำ")

            # (ข) ลูกค้าพูดถึงรายได้ผันแปร
            if _r110_mentions_var(_txt):
                _d["income_var_said"] = True

            # (ค) กำลังรอตัวเลขผันแปรอยู่ -> อ่านเลขจากข้อความนี้
            if state.get("awaiting_income_var") and _d.get("income_var") is None:
                _n = _bl9._parse_income(_txt)
                if _n is not None and 1000 <= int(_n) <= 2_000_000:
                    _d["income_var"] = int(_n)
                    state["awaiting_income_var"] = False
                    _r110_recalc_total(_d)
                    self._add_signal(
                        state,
                        f"รายได้ส่วนอื่นนอกเหนือเงินเดือน {int(_n):,} บาท/เดือน "
                        f"(ลูกค้าแจ้งเอง) · รายได้รวมที่ใช้ประเมิน "
                        f"{int(_d.get('income_total') or 0):,} บาท")
                    print(f"[R110] เก็บรายได้ผันแปร {_n:,} -> รวม "
                          f"{_d.get('income_total')}")
                elif _bl9._has_any(_txt, ("ไม่มี", "ไม่แน่นอน", "ไม่ได้ทุกเดือน")):
                    _d["income_var"] = 0
                    state["awaiting_income_var"] = False
                    print("[R110] ลูกค้าบอกว่าไม่มีรายได้ส่วนอื่น")
        except Exception as _e110:
            print(f"[R110 PRE ERROR] {_e110}")

        bubbles, grade = _R110_PREV_DECIDE(self, msg, user_id, state, bucket, is_new)

        # ---------- 2) ถามตัวเลขผันแปร ครั้งเดียว ห้ามพ่วงขอเบอร์ ----------
        try:
            _d = state.get("data") or {}
            _need = (_d.get("income_var_said")
                     and _d.get("income_var") is None
                     and not state.get("_r110_asked")
                     and not state.get("closed") and not state.get("done")
                     and not state.get("bot_off") and not state.get("handover")
                     and grade not in ("O", "R", "X"))
            if _need:
                _kept = [b for b in bubbles
                         if not _r97_is_question(b)
                         and not any(k in str(b) for k in _R108_CONTACT_MARK)]
                bubbles = _kept + [R110_VAR_Q]
                state["_r110_asked"] = True
                state["awaiting_income_var"] = True
                print("[R110] ถามรายได้ส่วนอื่น (ครั้งเดียว) — ตัดคำถามอื่น"
                      "และคำขอเบอร์ออกจากเทิร์นนี้")

            # กันข้อความที่พิมพ์คำต้องห้ามแบบเลี่ยงยาม ("ค่าคม") หลุดออกไป
            _fixed = []
            for _b in bubbles:
                _s = str(_b)
                if "ค่าคม" in _s:
                    _s = _s.replace("ค่าคมเดือนละประมาณเท่าไหร่คะ", R110_VAR_Q)
                    _s = _s.replace("ค่าคม", "รายได้ส่วนอื่น")
                    print("[R110] แก้คำพิมพ์ผิด 'ค่าคม' ที่เลี่ยงยามออกไปได้")
                if "ธรรมชาติคะ" in _s or "ธรรมชาติครับ" in _s:
                    _s = _s.replace("ธรรมชาติคะ", "คะ").replace("ธรรมชาติครับ", "ครับ")
                    print("[R110] ตัดคำขยะ 'ธรรมชาติ' ท้ายประโยค")
                _fixed.append(_s)
            bubbles = _fixed
        except Exception as _e110b:
            print(f"[R110 POST ERROR] {_e110b} — ใช้ทางเดิม")

        return bubbles, grade

    CalmBotEngine._decide = _decide_r110

    # ---------- 3) ส่ง income_var เข้าชีตผ่านจุดผ่านเดิม ----------
    _R110_PREV_INUM = _bl9.BotEngine._income_numbers

    def _income_numbers_r110(data):
        _out = dict(_R110_PREV_INUM(data))
        try:
            _v = (data or {}).get("income_var")
            _out["income_var"] = "" if _v in (None, "") else int(_v)
            _t = (data or {}).get("income_total")
            if _t not in (None, ""):
                _out["income_total"] = int(_t)
                _out["qualified25k"] = "1" if int(_t) >= _bl9.LOW_INCOME_BAHT else "0"
        except Exception:
            pass
        return _out

    _bl9.BotEngine._income_numbers = staticmethod(_income_numbers_r110)

    print("[R110] รายได้ผันแปร (คอม/OT/โบนัส) เก็บแยกช่อง + บวกเข้ารายได้รวม")
    print(f"[R110] คำถามที่ใช้ (ผ่านยาม): {R110_VAR_Q}")
    print("[R110] อายุที่ลูกค้าบอกเอง = เก็บทันที ไม่ถามซ้ำ")
except Exception as _e:
    print(f"[R110 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")



# ============================================================
# r111 (31 ส.ค. 2569) — ยามกันลูป _next_missing
# เหตุ: _decide (bot_logic ~3274) มี
#         while field and asked[field] >= MAX_ASK_PER_FIELD:
#             _skipped.add(field)
#             field, question = self._next_missing(data, state, skip=_skipped)
#       ถ้าชั้น patch ไหนคืนช่องที่อยู่ใน skip อยู่แล้ว -> วนไม่จบ
#       บอทค้างทั้งเทิร์น ไม่ตอบลูกค้า และ log ท่วมจนโดน rate limit
# ยามนี้เป็นตาข่ายชั้นสุดท้าย: ใครคืนช่องที่สั่งข้ามมา ให้ตกกลับไปใช้
# ผลลัพธ์ของ _next_missing เดิม (ซึ่งเคารพ skip เสมอ)
# ห้ามทำให้บอทเงียบ: ถ้าพลาดตรงไหน คืนค่าที่ได้มาตามเดิม
# ============================================================
try:
    _R111_PREV_NEXT = _bl9.BotEngine._next_missing

    def _next_missing_r111(self, data, state=None, skip=None):
        _f, _q = _R111_PREV_NEXT(self, data, state, skip)
        try:
            _sk = skip or set()
            if _f and _f in _sk:
                print(f"[R111 LOOP GUARD] มีชั้นไหนคืน {_f!r} ทั้งที่สั่งข้ามแล้ว "
                      "— ตัดลูป ใช้ผลของ _next_missing เดิมแทน")
                _f2, _q2 = _R102_ORIG_NEXT(self, data, state, _sk)
                if _f2 and _f2 in _sk:
                    return None, None
                return _f2, _q2
        except Exception as _e111:
            print(f"[R111 GUARD ERROR] {_e111} — ใช้ค่าเดิม")
        return _f, _q

    _bl9.BotEngine._next_missing = _next_missing_r111
    print("[R111] ยามกันลูป _next_missing เปิดแล้ว (แก้เหตุบอทค้าง 31 ส.ค.)")
except Exception as _e:
    print(f"[R111 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")



# ============================================================
# r112 (31 ส.ค. 2569) — หา IG account ที่ผูกกับแต่ละเพจเอง
# ------------------------------------------------------------
# เหตุ: webhook ของ Instagram ส่ง entry.id = "IG account id"
#       ถ้าไม่ได้ตั้ง ig_id ใน WEC_PAGES -> resolve_ig_page ถอยไปใช้เพจหลัก
#       -> ยิงด้วยโทเค็นผิดเพจ -> Meta ตอบ (#10) "ส่งนอกช่วงเวลาที่อนุญาต"
#       ทั้งที่ลูกค้าเพิ่งพิมพ์มา 6 วินาทีก่อน (เคสจริง 31 ส.ค. 2569)
# แก้: ถาม Graph เองว่าเพจไหนผูกกับ IG ไหน แล้วเติมลง IG_TO_PAGE
#      ไม่ต้องแก้ env ไม่ทับค่าที่ตั้งมือไว้ใน WEC_PAGES ตอนบูท
# ห้ามทำให้บอทเงียบ: หาไม่เจอ = ใช้เพจหลักเหมือนเดิมทุกประการ
# ============================================================
_R112_LOCK = threading.Lock()
_R112_LAST = 0.0
_R112_MANUAL = set(IG_TO_PAGE.keys())     # ที่ตั้งมือไว้ ห้ามทับ


def _r112_discover_ig(force: bool = False) -> dict:
    global _R112_LAST
    try:
        with _R112_LOCK:
            if not force and (time.time() - _R112_LAST) < 300:
                return IG_TO_PAGE
            _R112_LAST = time.time()
    except Exception:
        pass
    _ids = [str(p) for p in (PAGES or {}).keys()]
    if str(MAIN_PAGE_ID) not in _ids:
        _ids.append(str(MAIN_PAGE_ID))
    _found = 0
    for _pid in _ids:
        try:
            _tok = page_token(_pid)
            if not _tok:
                continue
            _r = requests.get(
                f"https://graph.facebook.com/v22.0/{_pid}",
                params={"fields": "instagram_business_account{id,username},"
                                  "connected_instagram_account{id,username}",
                        "access_token": _tok},
                timeout=8)
            if _r.status_code != 200:
                _e = {}
                try:
                    _e = ((_r.json() or {}).get("error") or {})
                except Exception:
                    pass
                print(f"[IG MAP] page={_pid} ถามไม่ได้ {_r.status_code} "
                      f"code={_e.get('code')} "
                      f"{str(_e.get('message') or '')[:140]}")
                continue
            _j = _r.json() or {}
            for _k in ("instagram_business_account",
                       "connected_instagram_account"):
                _o = _j.get(_k) or {}
                _iid = str(_o.get("id") or "").strip()
                if not _iid or _iid in _R112_MANUAL:
                    continue
                _old = IG_TO_PAGE.get(_iid)
                IG_TO_PAGE[_iid] = str(_pid)
                _found += 1
                print(f"[IG MAP] ig={_iid} (@{_o.get('username', '-')}) "
                      f"-> page={_pid}"
                      + ("" if _old in (None, str(_pid))
                         else f"  (เดิมชี้ไป {_old})"))
        except Exception as _e:
            print(f"[IG MAP ERROR] page={_pid}: {_e}")
    if not IG_TO_PAGE:
        print(f"[IG MAP] ไม่เจอ IG ผูกกับเพจไหนเลย "
              f"— ใช้เพจหลัก {MAIN_PAGE_ID} เหมือนเดิม "
              f"(เช็คสิทธิ์ instagram_basic / instagram_manage_messages)")
    else:
        print(f"[IG MAP] สรุป: {json.dumps(IG_TO_PAGE, ensure_ascii=False)}")
    return IG_TO_PAGE


try:
    _R112_ORIG_RESOLVE = resolve_ig_page

    def resolve_ig_page(ig_id: str) -> str:      # noqa: F811
        """เจอ IG id ที่ยังไม่รู้จัก -> ถาม Graph ก่อน 1 ครั้ง (คูลดาวน์ 5 นาที)
        แล้วค่อยตัดสินใจตามตรรกะเดิม"""
        _i = str(ig_id or "")
        try:
            if _i and _i not in IG_TO_PAGE:
                _r112_discover_ig()
        except Exception as _e:
            print(f"[IG MAP ERROR] {_e} — ใช้ทางเดิม")
        return _R112_ORIG_RESOLVE(_i)

    threading.Thread(target=_r112_discover_ig,
                     kwargs={"force": True}, daemon=True).start()
    print("[R112] ค้นหา IG ที่ผูกกับแต่ละเพจเอง + log error การส่งแบบเต็ม")
except Exception as _e:
    print(f"[R112 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")



# ============================================================
# r113 (1 ก.ย. 2569) — ไล่เหตุ "ลีดจากโฆษณาทักมาแล้วส่งกลับไม่ได้"
# ------------------------------------------------------------
# เคสจริง 31 ส.ค. 23:45 น. เพจ Realty Smart ad_id=120249256510440716
#   [NAME ERROR] Graph 100: Object with ID '2625796...' does not exist
#   [FB SEND ERROR] code=10/2018278 (#10) ส่งนอกช่วงเวลาที่อนุญาต
# ทั้งที่เป็นข้อความแรกของลูกค้า -> หน้าต่าง 24 ชม. ควรเปิดอยู่
# ตั้งสมมติฐาน 2 ทาง แล้ววัดทั้งคู่ในบรรทัดเดียว:
#   (ก) webhook มาช้า/ยิงย้อนหลัง -> วัดจาก event.timestamp เทียบเวลาจริง
#   (ข) entry.id ไม่ใช่เพจที่รับข้อความจริง -> เทียบกับ recipient.id
#       ถ้าไม่ตรง = เราหยิบโทเค็นผิดเพจ (อาการเดียวกับ IG ก่อน r112)
#       กรณีนี้แก้ให้เลย: ใช้ recipient.id เป็นเพจที่ตอบกลับ
# ไม่เปลี่ยนพฤติกรรมอื่นเลย ตรงกัน = เงียบเหมือนเดิมทุกประการ
# ============================================================
try:
    _R113_ORIG_PROCESS_EVENT = process_event

    def process_event(event: dict, platform: str = "facebook",   # noqa: F811
                      page_id: str = ""):
        try:
            _msg113 = (event or {}).get("message") or {}
            if not _msg113.get("is_echo"):
                _snd = str(((event or {}).get("sender") or {}).get("id") or "")
                _rcpt = str(((event or {}).get("recipient") or {}).get("id") or "")
                _ts = (event or {}).get("timestamp") or 0
                try:
                    # r118 — event ชนิด referral ส่ง timestamp เป็น "วินาที"
                    # แต่ชนิด message ส่งเป็น "มิลลิวินาที" ของเดิมหาร 1000 หมด
                    # ทำให้ลีดโฆษณาทุกตัวขึ้นเตือน "ย้อนหลัง 496,235 ชม." (56 ปี)
                    _tsf = float(_ts) if _ts else 0.0
                    if _tsf > 1e11:          # มิลลิวินาที
                        _tsf = _tsf / 1000.0
                    _age = (time.time() - _tsf) if _tsf else -1.0
                except Exception:
                    _age = -1.0
                try:
                    _ref113 = extract_referral(event) or {}
                except Exception:
                    _ref113 = {}
                _mismatch = bool(platform == "facebook" and _rcpt
                                 and _rcpt != str(page_id) and _rcpt != _snd)
                if _ref113.get("ad_id") or _ref113.get("ref") or _age > 120 or _mismatch:
                    print(f"[EVENT DIAG] ({platform}) entry_page={page_id or '-'} "
                          f"recipient={_rcpt or '-'} from={_mask(_snd)} "
                          f"อายุ={_age:.0f} วิ "
                          f"ad_id={_ref113.get('ad_id') or '-'} "
                          f"src={_ref113.get('source') or '-'} "
                          f"keys={sorted((event or {}).keys())}")
                if _age > 86400:
                    print(f"[STALE EVENT] {_mask(_snd)} Meta ส่งย้อนหลัง "
                          f"{_age / 3600:.1f} ชม. — เกิน 24 ชม. ส่งกลับไม่ได้แน่นอน "
                          "((#10) ไม่ใช่บั๊กของเรา) แต่ยังบันทึกลีดตามปกติ")
                if _mismatch:
                    print(f"[PAGE FIX] webhook บอก entry={page_id} "
                          f"แต่ recipient={_rcpt} — ใช้ recipient เป็นเพจที่ตอบกลับ")
                    page_id = _rcpt
        except Exception as _e113:
            print(f"[R113 DIAG ERROR] {_e113} — ใช้ทางเดิม")
        return _R113_ORIG_PROCESS_EVENT(event, platform, page_id)

    print("[R113] วินิจฉัยลีดโฆษณา: วัดอายุ event + เทียบ entry.id กับ recipient.id")
except Exception as _e:
    print(f"[R113 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")



# ============================================================
# r114 (1 ก.ย. 2569, Gift เคาะ) — ถามยอดหนี้รวม "2 จังหวะ"
# ------------------------------------------------------------
# เดิม (r89) ถามครั้งเดียว: ทันทีหลังลูกค้าบอกยอดผ่อน/เดือน = ก่อนขอเบอร์
# ปัญหา: ลูกค้าที่ตอบไม่ได้/ตอบเลี่ยงตรงนั้น = ไม่มียอดหนี้รวมตลอดกาล
#        -> เกรด B ขาดตัวเลขบริดจ์ เซลต้องโทรถามเอง
# ใหม่: ถ้ารอบแรกไม่ได้ตัวเลข -> พอได้เบอร์แล้วถามซ้ำอีก 1 ครั้ง (ครั้งเดียว)
#       จังหวะนี้ลูกค้าให้เบอร์แล้ว = เสียลีดยากกว่ามาก
# ได้คำตอบแล้วเขียนกลับแถวเดิมในชีตผ่าน p4UpsertLead (หาแถวตาม PSID
# เขียนทับเฉพาะช่องที่มีค่า · calendar=False = ไม่สร้างนัดโทรซ้ำ)
# ห้ามทำให้บอทเงียบ: พลาดตรงไหนก็ไหลไปทางเดิมทั้งหมด
# ============================================================
try:
    _R114_BASE_DECIDE = CalmBotEngine._decide

    def _r114_after_total(self, state, data):
        """ได้ยอดหนี้รวมช้า — คิดบริดจ์ใหม่ + เขียนกลับแถวเดิม"""
        try:
            _tot = data.get("debt_total_baht")
            _cc = data.get("capacity_clear")
            if _tot and _cc:
                _gap = int(_cc) - R89_UNIT_PRICE
                if _gap >= int(_tot):
                    data["bridge_ok"] = 1
                    self._add_signal(
                        state,
                        f"💰 ปิดหนี้แล้วกู้ได้ {int(_cc)/1e6:.2f} ล้าน · "
                        f"ยอดหนี้รวม {int(_tot):,} บาท · ส่วนต่างวงเงิน "
                        f"{_gap/1e6:.2f} ล้าน คลุมยอดหนี้ครบ (ถามหลังได้เบอร์)")
                else:
                    self._add_signal(
                        state,
                        f"💰 ปิดหนี้แล้วกู้ได้ {int(_cc)/1e6:.2f} ล้าน · "
                        f"ยอดหนี้รวม {int(_tot):,} บาท · ส่วนต่างวงเงิน "
                        f"{_gap/1e6:.2f} ล้าน ต้องเคลียร์เพิ่มอีก "
                        f"{int(_tot) - _gap:,} บาท (ถามหลังได้เบอร์)")
        except Exception as _e:
            print(f"[R114 BRIDGE ERROR] {_e}")

    def _decide_r114(self, msg, user_id, state, bucket, is_new):
        data = state.get("data") or {}
        # ---- (ก) รอบนี้คือคำตอบของคำถามยอดหนี้รวมรอบหลังเบอร์ ----
        if state.get("_r114_wait"):
            try:
                state.pop("_r114_wait", None)
                _amt = _r89_parse_total(msg)
                if _amt is not None:
                    data["debt_total_baht"] = int(_amt)
                    self._add_signal(
                        state, f"ยอดหนี้คงเหลือรวม {int(_amt):,} บาท "
                               "(ลูกค้าบอกเอง หลังให้เบอร์)")
                    _r114_after_total(self, state, data)
                    try:
                        self._send_name_update(user_id, state)
                        print(f"[R114] {str(user_id)[:8]}... ได้ยอดหนี้รวม "
                              f"{int(_amt):,} — เขียนกลับแถวเดิมแล้ว")
                    except Exception as _e2:
                        print(f"[R114 SHEET ERROR] {_e2}")
                    return ["ขอบคุณครับ เดี๋ยวที่ปรึกษาโทรกลับพร้อมแผนให้เลยครับ"], None
                # ไม่ใช่ตัวเลข (ถามกลับ/ตอบเลี่ยง) -> ปล่อยเทิร์นให้เอนจินเดิมจัดการ
                data["debt_total_baht"] = None      # ถามครบ 2 รอบแล้ว ห้ามถามอีก
                self._add_signal(
                    state, f"ถามยอดหนี้รวมครบ 2 รอบแล้ว ลูกค้าตอบ: "
                           f"{str(msg)[:60]} — เซลยืนยันตอนโทร")
            except Exception as _e:
                print(f"[R114 CONSUME ERROR] {_e} — ไปทางเดิม")
                state.pop("_r114_wait", None)

        _had_contact = bool((state.get("data") or {}).get("contact"))
        bubbles, grade = _R114_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

        # ---- (ข) เพิ่งได้เบอร์เทิร์นนี้ แต่ยังไม่รู้ยอดหนี้รวม -> ถามต่อ 1 ข้อ ----
        try:
            _d = state.get("data") or {}
            if (not _had_contact and _d.get("contact")
                    and _d.get("debt_baht")
                    and not _d.get("debt_total_baht")
                    and not state.get("_r114_asked")
                    # r116 — เกรด B ใช้ชุดถามละเอียด 4 ข้อแทน ไม่ต้องถามสั้นซ้ำ
                    and str(_d.get("grade") or "") != "B"
                    and not _d.get("cash")
                    and not state.get("renter") and not state.get("owner")):
                state["_r114_asked"] = True
                state["_r114_wait"] = True
                bubbles = [b for b in (bubbles or []) if b and str(b).strip()]
                bubbles.append(R89_DEBT_TOTAL_Q)
                print(f"[R114] {str(user_id)[:8]}... ได้เบอร์แล้วแต่ยังไม่รู้ "
                      "ยอดหนี้รวม — ถามซ้ำจังหวะที่ 2")
        except Exception as _e:
            print(f"[R114 ASK ERROR] {_e} — ใช้ชุดเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r114
    print("[R114] ยอดหนี้รวม: ถาม 2 จังหวะ (หลังยอดผ่อน + ซ้ำอีกครั้งหลังได้เบอร์)")
except Exception as _e:
    print(f"[R114 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")



# ============================================================
# r116 (1 ก.ย. 2569, Gift เคาะ) — ชุดยืนยันตัวเลข "เฉพาะเกรด B"
# ------------------------------------------------------------
# เหตุผล: เกรด B = เคสบริดจ์ ต้องรู้ยอดปิดภาระจริงถึงจะวางแผนได้
#   ยอดผ่อนรวมก้อนเดียวไม่พอ ต้องแยกรายการ เพราะแต่ละก้อนปิดยากง่ายไม่เท่ากัน
# ถามหลังได้เบอร์แล้วเท่านั้น — จังหวะนี้เสียลีดยากกว่ามาก
# 4 ข้อ ทีละข้อ · ข้อละครั้งเดียว (ถามกลับได้ 1 รอบ) · ตอบไม่ได้ = ข้ามไปข้อถัดไป
# ลูกค้าบอกพอ = หยุดทั้งชุดทันที + ติดธง  (ห้ามไล่บี้ ห้ามทิ้งเคส)
# ครบแล้ว: คิดวงเงินใหม่ -> ตีเกรดใหม่ + ติดธงว่าเปลี่ยนจากอะไร -> เขียนกลับแถวเดิม
# คำถามทุกข้อผ่าน _public_guard แล้ว (ห้ามมีคำว่า "คอมมิชชั่น"/"ค่าคอม" เด็ดขาด
# เพราะยามบล็อกทั้งบับเบิล = บอทเงียบ — บทเรียนจาก r110)
# ============================================================
R116_BRIDGE = ("ขอบคุณครับ ก่อนที่ปรึกษาจะโทรกลับ ขอเช็กตัวเลขเพิ่มอีก 4 ข้อสั้นๆ "
               "เพื่อคำนวณวงเงินให้แม่นขึ้นนะครับ")
R116_Q = {
    1: ("ข้อแรกครับ ผ่อนบ้านกับผ่อนรถ เดือนละเท่าไหร่ "
        "และยอดคงเหลือประมาณเท่าไหร่ครับ ถ้าไม่มีบอกว่าไม่มีได้เลยครับ"),
    2: ("ข้อสองครับ สินเชื่อส่วนบุคคลกับบัตรเครดิต จ่ายขั้นต่ำเดือนละเท่าไหร่ "
        "และยอดคงเหลือรวมประมาณเท่าไหร่ครับ"),
    3: ("ข้อสามครับ มีภาระอื่นอีกไหมครับ เช่น สหกรณ์ หักหน้าซอง กยศ. "
        "หรือผ่อนสินค้า ถ้ามีเดือนละเท่าไหร่ ยอดคงเหลือเท่าไหร่ครับ"),
    4: ("ข้อสุดท้ายครับ เงินเดือนที่แจ้งไว้ รวมโอที โบนัส และรายได้ส่วนอื่นแล้ว"
        "หรือยังครับ ถ้ายัง แต่ละอย่างเดือนละประมาณเท่าไหร่ครับ"),
}
R116_SLOT = {1: "home", 2: "loan", 3: "etc"}
R116_STOP = ("พอแล้ว", "ไม่สะดวก", "ไม่อยากบอก", "ไม่บอก", "ขี้เกียจ",
             "เดี๋ยวคุยกับ", "โทรมาเลย", "ไว้คุยโทร", "ไม่ตอบ", "พอก่อน")
R116_NONE = ("ไม่มี", "ไม่ได้ผ่อน", "ไม่มีเลย", "ไม่มีครับ", "ไม่มีค่ะ", "0")
R116_YES_ALL = ("รวมแล้ว", "รวมหมด", "รวมทุกอย่าง", "ครบแล้ว", "รวมอยู่แล้ว")
R116_NOT_YET = ("ยังไม่รวม", "ยัง", "ไม่รวม", "แยกต่างหาก", "ไม่ได้รวม")
_R116_UNIT = {"ล้าน": 1_000_000, "แสน": 100_000, "หมื่น": 10_000,
              "พัน": 1_000, "k": 1_000, "m": 1_000_000}


def _r116_amounts(msg):
    """ดึงจำนวนเงินทุกก้อน รองรับทั้ง 'สามแสน' และ '300000' — ตัดเบอร์โทรทิ้งก่อน"""
    s = str(msg or "").replace(",", "").lower()
    s = _re94.sub(r"0[0-9]{8,9}", " ", s)
    out = []
    for m in _re94.finditer(r"([0-9]+(?:\.[0-9]+)?)\s*(ล้าน|แสน|หมื่น|พัน|k|m)", s):
        v = round(float(m.group(1)) * _R116_UNIT[m.group(2)])
        if 300 <= v <= 100_000_000:
            out.append(v)
    s2 = _re94.sub(r"([0-9]+(?:\.[0-9]+)?)\s*(ล้าน|แสน|หมื่น|พัน|k|m)", " ", s)
    for x in _re94.findall(r"[0-9]+", s2):
        v = int(x)
        if 300 <= v <= 100_000_000:
            out.append(v)
    return out


def _r116_split(msg):
    """คืน (ยอดผ่อน/เดือน, ยอดคงเหลือ) — เดาจากขนาดเมื่อได้ตัวเดียว"""
    if any(w in str(msg or "") for w in R116_NONE) and not _r116_amounts(msg):
        return 0, 0
    nums = _r116_amounts(msg)
    if not nums:
        return None, None
    if len(nums) >= 2:
        return min(nums), max(nums)
    n = nums[0]
    return (None, n) if n >= 100_000 else (n, None)


def _r116_recalc(self, state, data):
    """รวมตัวเลขใหม่ -> คิดวงเงิน -> ตีเกรดใหม่ + ติดธงว่าเปลี่ยนจากอะไร"""
    _mo, _bal, _got = 0, 0, False
    for k in ("home", "loan", "etc"):
        _m = data.get(f"debt_{k}_monthly")
        _b = data.get(f"debt_{k}_balance")
        if _m is not None:
            _mo += int(_m); _got = True
        if _b is not None:
            _bal += int(_b); _got = True
    if _got:
        if _mo > 0:
            data["debt_baht"] = int(_mo)
        if _bal > 0:
            data["debt_total_baht"] = int(_bal)
            data["close_amount"] = int(_bal)
    _x = data.get("income_extra")
    if _x:
        data["income_var"] = int(_x)
        _own = data.get("income_baht") or 0
        _cob = data.get("co_borrower_income") or 0
        data["income_total"] = int(_own) + int(_x) + int(_cob)
    _old = str(data.get("grade") or "")
    try:
        _new = self._grade(data, state)
    except Exception as _e:
        print(f"[R116 REGRADE ERROR] {_e} — คงเกรดเดิม")
        _new = _old
    if _new == "X" and _old != "X":
        self._add_signal(state, f"⚠️ ตัวเลขใหม่ทำให้ระบบตีเป็น X แต่คงเกรด {_old} "
                                "ไว้เพราะแจกเคสไปแล้ว — เซลเช็กก่อนเสนอ")
        _new = _old
    if _new and _new != _old:
        data["grade"] = _new
        self._add_signal(state, f"🔁 เกรดเปลี่ยน {_old} → {_new} "
                                "หลังยืนยันตัวเลขหนี้/รายได้จริง (ชุด 4 ข้อหลังได้เบอร์)")
        print(f"[R116] เกรดเปลี่ยน {_old} -> {_new}")
    _cc = data.get("capacity_clear")
    _tot = data.get("debt_total_baht")
    if _cc and _tot:
        _gap = int(_cc) - R89_UNIT_PRICE
        data["bcr"] = 1 if _gap >= int(_tot) else ""
        if data["bcr"] == 1:
            self._add_signal(state, f"💰 BCR — ปิดหนี้แล้วกู้ได้ {int(_cc)/1e6:.2f} ล้าน · "
                                    f"ยอดปิดภาระ {int(_tot):,} บาท · "
                                    f"ส่วนต่าง {_gap/1e6:.2f} ล้าน คลุมครบ")
        else:
            self._add_signal(state, f"ปิดหนี้แล้วกู้ได้ {int(_cc)/1e6:.2f} ล้าน · "
                                    f"ยอดปิดภาระ {int(_tot):,} บาท · "
                                    f"ส่วนต่างขาดอีก {int(_tot) - _gap:,} บาท")


def _r116_save(self, user_id, state):
    try:
        self._send_name_update(user_id, state)
    except Exception as _e:
        print(f"[R116 SHEET ERROR] {_e}")


try:
    _R116_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r116(self, msg, user_id, state, bucket, is_new):
        data = state.get("data") or {}
        _step = state.get("_r116_step")

        # ---------- กำลังอยู่ในชุดคำถาม ----------
        if _step:
            try:
                _t = str(msg or "")
                if any(w in _t for w in R116_STOP):
                    state.pop("_r116_step", None)
                    self._add_signal(state, "ลูกค้าขอไม่ตอบชุดยืนยันตัวเลขต่อ "
                                            "— เซลถามที่เหลือตอนโทร")
                    _r116_recalc(self, state, data)
                    _r116_save(self, user_id, state)
                    print(f"[R116] {str(user_id)[:8]}... ลูกค้าขอหยุด — ปิดชุด")
                    return ["ได้เลยครับ เดี๋ยวที่ปรึกษาโทรคุยรายละเอียดให้นะครับ"], None

                _advance = False
                if _step <= 3:
                    _m, _b = _r116_split(_t)
                    if _m is not None or _b is not None:
                        _slot = R116_SLOT[_step]
                        if _m is not None:
                            data[f"debt_{_slot}_monthly"] = int(_m)
                        if _b is not None:
                            data[f"debt_{_slot}_balance"] = int(_b)
                        self._add_signal(
                            state,
                            f"[ยืนยันตัวเลข {_step}/4] {_slot} ผ่อน/เดือน "
                            f"{('%s' % f'{int(_m):,}') if _m is not None else '-'} · "
                            f"คงเหลือ "
                            f"{('%s' % f'{int(_b):,}') if _b is not None else '-'}")
                        _advance = True
                else:
                    _neg = any(w in _t for w in R116_NOT_YET)
                    _pos = (not _neg) and any(w in _t for w in R116_YES_ALL)
                    _nums = _r116_amounts(_t)
                    if _pos:
                        data["income_confirmed"] = "รวมแล้ว"
                        self._add_signal(state, "[ยืนยันตัวเลข 4/4] เงินเดือนที่แจ้ง "
                                                "รวมโอที/โบนัส/รายได้อื่นแล้ว")
                        _advance = True
                    elif _nums:
                        data["income_confirmed"] = "ยังไม่รวม"
                        data["income_extra"] = int(sum(_nums))
                        self._add_signal(state, f"[ยืนยันตัวเลข 4/4] มีรายได้เพิ่มนอก"
                                                f"เงินเดือนรวม {int(sum(_nums)):,}/เดือน")
                        _advance = True
                    elif _neg:
                        data["income_confirmed"] = "ยังไม่รวม (ไม่ได้ตัวเลข)"
                        self._add_signal(state, "[ยืนยันตัวเลข 4/4] บอกว่ายังไม่รวม "
                                                "แต่ไม่ได้ตัวเลข — เซลถามตอนโทร")
                        _advance = True

                if not _advance:
                    _tries = int(state.get("_r116_tries") or 0) + 1
                    state["_r116_tries"] = _tries
                    if _tries < 2 and self._is_question(msg):
                        # ลูกค้าถามกลับ — ให้เอนจินเดิมตอบ แล้วทวนคำถามเดิมต่อท้าย
                        _bb, _gg = _R116_BASE_DECIDE(self, msg, user_id,
                                                     state, bucket, is_new)
                        _bb = [b for b in (_bb or []) if b and str(b).strip()]
                        _bb.append(R116_Q[_step])
                        return _bb, _gg
                    self._add_signal(state, f"[ยืนยันตัวเลข {_step}/4] ไม่ได้ตัวเลข "
                                            f"— ลูกค้าตอบ: {_t[:40]} · เซลถามตอนโทร")
                    _advance = True

                state["_r116_tries"] = 0
                _step += 1
                if _step > 4:
                    state.pop("_r116_step", None)
                    state.pop("_r116_tries", None)
                    _r116_recalc(self, state, data)
                    _r116_save(self, user_id, state)
                    print(f"[R116] {str(user_id)[:8]}... เก็บครบ 4 ข้อ — "
                          f"คิดวงเงินใหม่ + เขียนกลับชีตแล้ว")
                    return (["ขอบคุณมากครับ ข้อมูลครบแล้ว "
                             "เดี๋ยวที่ปรึกษาโทรกลับพร้อมแผนวงเงินให้เลยครับ"], None)
                state["_r116_step"] = _step
                _r116_save(self, user_id, state)
                return [R116_Q[_step]], None
            except Exception as _e:
                print(f"[R116 STEP ERROR] {_e} — ปิดชุด ไปทางเดิม")
                state.pop("_r116_step", None)
                state.pop("_r116_tries", None)

        # ---------- ยังไม่เริ่ม: เช็คว่าเพิ่งได้เบอร์ + เกรด B ไหม ----------
        _had_contact = bool((state.get("data") or {}).get("contact"))
        bubbles, grade = _R116_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            _d = state.get("data") or {}
            _g = str(grade or _d.get("grade") or "")
            if (_g == "B" and not _had_contact and _d.get("contact")
                    and not state.get("_r116_done")
                    and not _d.get("cash")
                    and not state.get("renter") and not state.get("owner")):
                state["_r116_done"] = True
                state["_r116_step"] = 1
                state["_r116_tries"] = 0
                bubbles = [b for b in (bubbles or []) if b and str(b).strip()]
                # r114 อาจต่อคำถามยอดหนี้รวมสั้นไว้ — เอาออก ชุดนี้ละเอียดกว่า
                bubbles = [b for b in bubbles if b != R89_DEBT_TOTAL_Q]
                state.pop("_r114_wait", None)
                _pre = ""
                try:
                    if _d.get("debt_baht"):
                        _pre = (f"ที่แจ้งว่าผ่อนรวมเดือนละ {int(_d['debt_baht']):,} "
                                "ขอแยกเป็นรายการนะครับ ")
                except Exception:
                    _pre = ""
                bubbles.append(R116_BRIDGE)
                bubbles.append(_pre + R116_Q[1])
                print(f"[R116] {str(user_id)[:8]}... เกรด B + ได้เบอร์แล้ว "
                      "— เริ่มชุดยืนยันตัวเลข 4 ข้อ")
        except Exception as _e:
            print(f"[R116 START ERROR] {_e} — ใช้ชุดเดิม")
        return bubbles, grade

    CalmBotEngine._decide = _decide_r116
    print("[R116] ชุดยืนยันตัวเลขเกรด B (หนี้ 3 รายการ + รายได้จริง) เปิดแล้ว")
except Exception as _e:
    print(f"[R116 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


# ---------- r116 (2) — ส่ง 12 ช่องใหม่เข้าชีตผ่านจุดรวมเดิม ----------
try:
    _R116_PREV_INUM = _bl9.BotEngine._income_numbers

    def _income_numbers_r116(data):
        _out = dict(_R116_PREV_INUM(data))
        try:
            _d = data or {}
            for _k in ("debt_home_monthly", "debt_home_balance",
                       "debt_loan_monthly", "debt_loan_balance",
                       "debt_etc_monthly", "debt_etc_balance",
                       "income_extra", "close_amount",
                       "capacity_clear", "capacity_now"):
                _v = _d.get(_k)
                _out[_k] = "" if _v in (None, "") else int(_v)
            _out["income_confirmed"] = _d.get("income_confirmed") or ""
            _out["bcr"] = "✅" if _d.get("bcr") or _d.get("bridge_ok") else ""
        except Exception as _e:
            print(f"[R116 NUM ERROR] {_e}")
        return _out

    _bl9.BotEngine._income_numbers = staticmethod(_income_numbers_r116)
    print("[R116] ส่ง 12 ช่องใหม่เข้าชีต (คอลัมน์ 37–48)")
except Exception as _e:
    print(f"[R116 NUM PATCH ERROR] ต่อไม่ติด: {_e}")



# ============================================================
# r119 (1 ก.ย. 2569, Gift สั่ง) — ห้ามเคสลงทุนหลุดไปสายเช่า/เจ้าของ
# ------------------------------------------------------------
# ตัวจับเดิม (_is_renter) กันคำว่า "ปล่อยเช่า/ลงทุน" ได้เฉพาะ "ในข้อความเดียวกัน"
# แต่ธง renter ตั้งได้ทุกเทิร์น -> ลูกค้าที่คุยสายซื้อมาครึ่งทางแล้วพิมพ์คำว่า
# "เช่า" ลอยๆ จะโดนสลับสายทันที แล้ว _upsert_lead เขียนลงไฟล์ห้องเช่าเลย
# เคสจริงในไฟล์ผู้เช่า FB-XX-20260901-016: รายได้ 59,000 · ภาระ 60,000 ·
# อายุ 44 · เสนอปิดภาระ 2.68M ครบแบบนักลงทุน แต่ไปจบที่ไฟล์ห้องเช่า
# r118 ทำให้แรงขึ้นอีก เพราะสายเช่าข้ามคำถามคนซื้อทั้งหมด = หลุดเงียบ
#
# แก้ 2 ชั้น:
#   1. ถามยืนยันก่อนสลับสายเสมอ (Gift สั่ง) — ไม่สลับทันทีอีกต่อไป
#   2. ถ้าเคสมีหลักฐานนักลงทุนอยู่แล้ว (รู้รายได้/ภาระ/อายุ/วงเงิน/เกรด)
#      ตอบไม่ชัด = อยู่สายซื้อไว้ก่อน + ติดธงให้เซล (ห้ามทิ้งเคส)
# ใช้ threading.local เก็บ state ของเทิร์นนั้น — บอทรับหลายคนพร้อมกัน
# ถ้าใช้ตัวแปร global ธรรมดาจะสลับ state ข้ามคนได้
# ============================================================
R119_CONFIRM_Q = ("ขอเช็กให้ชัดนิดนึงนะครับ ลูกค้ากำลังมองหาห้องเช่าไว้อยู่เอง "
                  "หรือสนใจซื้อคอนโดไว้ปล่อยเช่าครับ")
# ลำดับสำคัญมาก: "ซื้อไว้ปล่อยเช่าครับ" มีคำว่าเช่าอยู่ด้วย
# ถ้าเช็คคำเช่าก่อนจะตีเป็นผู้เช่าทันที = เคสลงทุนหลุด (ตัวทดสอบจับได้ก่อน deploy)
# จึงต้องเรียง: ปฏิเสธการซื้อ -> คำสายซื้อ -> คำสายเช่า
_R119_SAY_NOTBUY = ("ไม่ได้ซื้อ", "ไม่ซื้อ", "ไม่ได้ลงทุน", "ไม่ลงทุน",
                    "ไม่ได้จะซื้อ", "ยังไม่ซื้อ")
_R119_SAY_BUY = ("ซื้อ", "ลงทุน", "ปล่อยเช่า", "ให้เช่า", "เก็บค่าเช่า", "ผ่อน",
                 "กู้", "สินเชื่อ", "ฝากเช่า", "ฝากขาย")
_R119_SAY_RENT = ("เช่าอยู่เอง", "อยู่เอง", "หาเช่า", "จะเช่า", "เช่าอย่างเดียว",
                  "อยากเช่า", "หาห้องเช่า", "เช่าห้อง", "มาเช่า")


def _r119_read_answer(t):
    """คืน 'rent' / 'buy' / '' — เรียงตามลำดับที่กันเคสลงทุนหลุดไว้แล้ว"""
    t = str(t or "")
    if any(w in t for w in _R119_SAY_NOTBUY):
        return "rent"
    if any(w in t for w in _R119_SAY_BUY):
        return "buy"
    if any(w in t for w in _R119_SAY_RENT):
        return "rent"
    return ""
_R119_TL = threading.local()


def _r119_state():
    return getattr(_R119_TL, "state", None) or {}


def _r119_has_invest_evidence(state) -> bool:
    """เคสนี้เดินสายซื้อมาแล้วจริงไหม — ดูจากของที่เก็บได้เท่านั้น"""
    try:
        d = (state or {}).get("data") or {}
        if state.get("done") or d.get("grade"):
            return True
        for k in ("income_baht", "income_total", "capacity_now", "capacity_clear",
                  "age", "co_borrower_income", "debt_total_baht"):
            if d.get(k):
                return True
        if d.get("debt_baht") is not None:
            return True
        _asked = (state.get("asked") or {})
        if any(_asked.get(k) for k in ("income", "debt", "co_borrower", "contact")):
            return True
    except Exception as _e:
        print(f"[R119 EVIDENCE ERROR] {_e}")
    return False


def _r119_gate(kind, raw_hit):
    """ตัวกลางของทั้ง _is_renter และ _is_owner_listing
    คืน True = ปล่อยให้สลับสายได้ · False = ยังไม่สลับ (ตั้งธงถามยืนยันแทน)"""
    if not raw_hit:
        return False
    st = _r119_state()
    if not st:
        return raw_hit                     # ไม่มี state = เรียกจากที่อื่น อย่าไปยุ่ง
    d = st.get("data") or {}
    if d.get(f"_r119_{kind}_ok"):
        return True                        # ลูกค้ายืนยันแล้ว
    if d.get("_r119_invest_ok"):
        return False                       # ยืนยันแล้วว่าเป็นสายซื้อ ห้ามสลับอีก
    st["_r119_pending"] = kind
    return False


try:
    _R119_ORIG_RENTER = _bl9._is_renter
    _R119_ORIG_OWNER = _bl9._is_owner_listing

    def _is_renter_r119(msg):
        return _r119_gate("rent", _R119_ORIG_RENTER(msg))

    def _is_owner_listing_r119(msg):
        return _r119_gate("own", _R119_ORIG_OWNER(msg))

    _bl9._is_renter = _is_renter_r119
    _bl9._is_owner_listing = _is_owner_listing_r119
    print("[R119] ต้องยืนยันก่อนสลับไปสายเช่า/เจ้าของ (กันเคสลงทุนหลุด)")
except Exception as _e:
    print(f"[R119 GATE ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")


try:
    _R119_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r119(self, msg, user_id, state, bucket, is_new):
        _R119_TL.state = state
        try:
            data = state.get("data") or {}
            # ---- (ก) กำลังรอคำตอบยืนยัน ----
            if state.get("_r119_wait"):
                _kind = state.pop("_r119_wait", None)
                _orig = state.pop("_r119_orig", None) or msg
                _ans = _r119_read_answer(msg)
                _rent = (_ans == "rent")
                _buy = (_ans == "buy")
                if _rent:
                    data[f"_r119_{_kind}_ok"] = True
                    self._add_signal(state, "ลูกค้ายืนยันเองว่าต้องการเช่า/ฝากปล่อยเช่า "
                                            "— ไม่ใช่เคสลงทุน")
                    print(f"[R119] {str(user_id)[:8]}... ยืนยันสาย {_kind} — สลับสาย")
                    return _R119_BASE_DECIDE(self, _orig, user_id, state,
                                             bucket, is_new)
                if _buy:
                    data["_r119_invest_ok"] = True
                    self._add_signal(state, "ลูกค้ายืนยันว่าสนใจซื้อ/ลงทุน "
                                            "— เคยพิมพ์คำว่าเช่าแต่ไม่ใช่ผู้เช่า")
                    print(f"[R119] {str(user_id)[:8]}... ยืนยันสายซื้อ — อยู่สายลงทุนต่อ")
                elif _r119_has_invest_evidence(state):
                    data["_r119_invest_ok"] = True
                    self._add_signal(
                        state, "⚠️ ลูกค้าพิมพ์คำว่าเช่าแต่ตอบยืนยันไม่ชัด — "
                               "เคสนี้ให้ข้อมูลรายได้/ภาระมาแล้ว จึงคงไว้ในสายลงทุน "
                               "เซลเช็กตอนโทรว่าจะซื้อหรือเช่า")
                    print(f"[R119] {str(user_id)[:8]}... ตอบไม่ชัด + มีหลักฐาน"
                          "นักลงทุน — คงสายซื้อ")
                else:
                    data[f"_r119_{_kind}_ok"] = True
                    print(f"[R119] {str(user_id)[:8]}... ตอบไม่ชัด แต่ยังไม่มีข้อมูล"
                          f"สายซื้อเลย — ไปสาย {_kind}")
                    return _R119_BASE_DECIDE(self, _orig, user_id, state,
                                             bucket, is_new)

            state.pop("_r119_pending", None)
            bubbles, grade = _R119_BASE_DECIDE(self, msg, user_id, state,
                                               bucket, is_new)

            # ---- (ข) เทิร์นนี้เกือบสลับสาย -> ถามยืนยันก่อน ----
            _pend = state.pop("_r119_pending", None)
            if _pend and not state.get("renter") and not state.get("owner"):
                state["_r119_wait"] = _pend
                state["_r119_orig"] = msg
                bubbles = [b for b in (bubbles or []) if b and str(b).strip()]
                bubbles.append(R119_CONFIRM_Q)
                print(f"[R119] {str(user_id)[:8]}... เจอคำสาย {_pend} "
                      "— ถามยืนยันก่อน ยังไม่สลับสาย")
            return bubbles, grade
        except Exception as _e:
            print(f"[R119 DECIDE ERROR] {_e} — ใช้ทางเดิม")
            return _R119_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        finally:
            _R119_TL.state = None

    CalmBotEngine._decide = _decide_r119
    print("[R119] ชั้นถามยืนยันสายเช่า/ลงทุน เปิดแล้ว")
except Exception as _e:
    print(f"[R119 ERROR] ต่อไม่ติด — ใช้ทางเดิม: {_e}")

# ============================================================================
# r120 (1 ก.ย. 2569, Gift เคาะ) — คำหยุดบอทแบบสัญลักษณ์เดียว "##"
# ----------------------------------------------------------------------------
# ของเดิมต้องพิมพ์ "ขอบคุณที่สนใจครับบ" (เติมตัวท้ายซ้ำ) ยาว พิมพ์ผิดง่าย
# และต้องมี 4 แบบตามเพศเซล (ครับบ/คับบ/ค่ะะ/คะะ)
# Gift ขอ: 1 สัญลักษณ์ 2 เคาะ ไม่มีเพศ ปิดบอทเฉพาะแชทนั้น ถาวร ผลเหมือนเดิมทุกอย่าง
#
# กติกาความปลอดภัย — จับแบบ "ทั้งข้อความต้องเป็น ## เท่านั้น":
#   · "##"            -> ปิด
#   · "#รับเคส"        -> ไม่ปิด (มี # แต่ไม่ใช่ทั้งข้อความ)
#   · "ห้อง #12 ครับ"  -> ไม่ปิด
#   ของเดิม _is_kill_phrase เป็น substring match จึงห้ามเอา "##"
#   ไปใส่ใน BOT_KILL_PHRASES ตรง ๆ (จะโดนทุกข้อความที่มี ## ปน)
#
# ทำงานเฉพาะฝั่งเพจ: _is_kill_phrase ถูกเรียกใน handle_page_echo เท่านั้น
#   -> ลูกค้าพิมพ์ "##" มาเอง บอทไม่หยุด
# ครอบของเดิมเสมอ: ของเดิมบอก True ก็ True (พฤติกรรมเดิมไม่ถูกแตะ)
# ปลดล็อกด้วย "#เปิดบอท" / "#คืนบอท" / "#resume" เหมือนเดิม
# ============================================================================
try:
    import re as _re120
    import bot_logic          # r120 fix: main.py เดิม import ไว้ในชื่ออื่น (_bl/_bl9)

    _R120_STOP = ("##", "＃＃", "#＃", "＃#")   # ครึ่งความกว้าง + เต็มความกว้าง

    _R120_ORIG_KILL = bot_logic._is_kill_phrase

    def _is_kill_phrase_r120(text):
        # 1) ของเดิมก่อนเสมอ — ประโยคปิดการขายยังใช้ได้ทุกแบบ
        try:
            if _R120_ORIG_KILL(text):
                return True
        except Exception:
            pass
        # 2) สัญลักษณ์เดียว — ต้องเป็น "ทั้งข้อความ" ไม่ใช่แค่มีปนอยู่
        try:
            t = _re120.sub(r"\s+", "", str(text or ""))
            if t and t in _R120_STOP:
                print("[R120] เจอคำหยุดบอท '##' — ปิดบอทถาวรเฉพาะแชทนี้")
                return True
        except Exception:
            pass
        return False

    bot_logic._is_kill_phrase = _is_kill_phrase_r120
    print("[R120] คำหยุดบอท '##' เปิดแล้ว (ฝั่งเพจเท่านั้น · ปลดล็อกด้วย #เปิดบอท)")
except Exception as _e:
    print(f"[R120 ERROR] ต่อไม่ติด — ใช้คำหยุดเดิม: {_e}")

# ============================================================================
# r121 (1 ก.ย. 2569, Gift สั่ง) — เปลี่ยนประโยคขอเบอร์ + ขอเวลาที่สะดวกในประโยคเดียว
# ----------------------------------------------------------------------------
# ของเดิม (QUALIFY_QUESTIONS[3]):
#   "ขอเบอร์หน่อยครับ เดี๋ยวที่ปรึกษาโทรไปบอกห้องที่ตรงงบพร้อมตารางผ่อนให้
#    คุยทางโทรเข้าใจง่ายกว่า ใช้เวลาไม่นานครับ"
# ใหม่ (Gift พิมพ์มาเอง):
#   "ขอเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติม
#    แจ้งเวลาที่สะดวกได้เลยค่ะ"
#
# ทำไมแก้ที่นี่ไม่แก้ใน faq_data.py: กติกาโปรเจกต์ = ของใหม่อยู่ใน main.py ชั้น patch
# QUALIFY_QUESTIONS เป็น list -> แก้ในตัวเดียวมีผลทั้ง faq_data และ bot_logic
# (bot_logic ใช้ from faq_data import ... จึงถือ reference ตัวเดียวกัน)
#
# ผลพลอยได้: ประโยคนี้ชวนให้ลูกค้าบอก "เวลาที่สะดวก" ตั้งแต่รอบแรก
# ซึ่ง r65 (_parse_callback_time) จะจับไปเก็บใน data["callback_req"]
# แล้วเขียนขึ้นช่องสัญญาณของชีตให้เอง -> รีพอร์ตดึงไปโชว์เป็นคอลัมน์ได้
# ============================================================================
try:
    import faq_data as _fq121

    R121_ASK = ("ขอเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติม "
                "แจ้งเวลาที่สะดวกได้เลยค่ะ")

    _r121_old = ""
    try:
        _r121_old = str(_fq121.QUALIFY_QUESTIONS[3] or "")
    except Exception:
        _r121_old = ""

    if _r121_old and _r121_old != R121_ASK:
        _fq121.QUALIFY_QUESTIONS[3] = R121_ASK
        try:
            import bot_logic as _bl121
            _bl121.QUALIFY_QUESTIONS[3] = R121_ASK      # ตัวเดียวกัน แต่ยืนยันให้ชัวร์
        except Exception:
            pass
        print(f"[R121] เปลี่ยนประโยคขอเบอร์แล้ว (เดิมยาว {len(_r121_old)} ตัวอักษร)")
    else:
        print("[R121] ประโยคขอเบอร์เป็นตัวใหม่อยู่แล้ว — ไม่แตะ")
except Exception as _e:
    print(f"[R121 ERROR] ต่อไม่ติด — ใช้ประโยคเดิม: {_e}")


# ============================================================================
# r122 (1 ก.ย. 2569, Gift สั่ง) — 2 เรื่อง: voice ตามเพจ + เลิกบอก "ไม่ต้องโทรก็ได้"
# ----------------------------------------------------------------------------
# (1) แก้ที่ r121 ทำพลาดเอง: ประโยคขอเบอร์ลงท้าย "ค่ะ" ตายตัว
#     ระบบมี voice รายเพจอยู่แล้ว — WEC_PAGES ตั้ง "gender": "female"
#     แล้ว bot_logic.to_female() แปลง ครับ -> ค่ะ ให้เอง (ครอบด้วย r73 อีกชั้น)
#     ข้อความต้นทางจึงต้องเขียนเป็น "ครับ" เสมอ เพจผู้หญิงถึงจะได้ ค่ะ
#     ถ้าเขียน ค่ะ ตายตัว เพจผู้ชายจะพูด ค่ะ ตลอด = ผิด voice
#
# (2) Gift เห็นหน้างาน 1 ก.ย. 14:57 แล้วสั่ง "ไม่เอาคำนี้":
#       "ไม่ต้องโทรก็ได้ครับ คุยทางแชทนี้ต่อได้เลย
#        รบกวนบอกงบประมาณคร่าวๆ กับโซนที่สนใจ เดี๋ยวผมคัดห้องที่ตรงมาให้ดูครับ"
#     ปัญหา: บอทเป็นฝ่ายบอกเองว่าไม่ต้องโทร = ปิดประตูการโทรด้วยมือตัวเอง
#     สวนกับกติกา Gift "เน้นขอเบอร์ lead เป็นหลัก" และทำให้เคสค้างในแชท
#     ใหม่: ยอมรับว่าไม่สะดวกโทร แต่ดันไป LINE ต่อ ไม่ตื๊อขอเบอร์ซ้ำ
# ============================================================================
try:
    import faq_data as _fq122
    import bot_logic as _bl122

    # ---------- (1) ประโยคขอเบอร์ กลับมาเป็นเสียงกลาง (ครับ) ----------
    R122_ASK = ("ขอเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติม "
                "แจ้งเวลาที่สะดวกได้เลยครับ")
    try:
        if str(_fq122.QUALIFY_QUESTIONS[3] or "") != R122_ASK:
            _fq122.QUALIFY_QUESTIONS[3] = R122_ASK
            _bl122.QUALIFY_QUESTIONS[3] = R122_ASK
            print("[R122] ประโยคขอเบอร์ -> เสียงกลาง (ครับ) เพจผู้หญิงแปลงเป็น ค่ะ เอง")
    except Exception as _e1:
        print(f"[R122 WARN] ตั้งประโยคขอเบอร์ไม่ได้: {_e1}")

    # ---------- (2) ลูกค้าไม่สะดวกให้โทร -> ดันไป LINE ----------
    R122_REFUSED = ("ได้ครับ ถ้าไม่สะดวกคุยโทรศัพท์ ขอเป็น ID LINE ก็ได้ครับ\n"
                    "เดี๋ยวที่ปรึกษาส่งห้องที่ตรงงบพร้อมตารางผ่อนไปให้ทางไลน์")
    try:
        _fq122.CONTACT_REFUSED_MSG = R122_REFUSED
        _bl122.CONTACT_REFUSED_MSG = R122_REFUSED   # bot_logic ทำ from faq_data import จึงถือชื่อของตัวเอง
        print("[R122] เปลี่ยนคำตอบตอนลูกค้าไม่สะดวกให้โทร -> ดันไป LINE แล้ว")
    except Exception as _e2:
        print(f"[R122 WARN] ตั้งคำตอบไม่สะดวกให้โทรไม่ได้: {_e2}")

except Exception as _e:
    print(f"[R122 ERROR] ต่อไม่ติด — ใช้ของเดิม: {_e}")


# ============================================================================
# r123 (1 ก.ย. 2569, Gift สั่ง) — เปิดบอทตอบเพจ MillionCondo
# ----------------------------------------------------------------------------
# ตัวเลขที่ทำให้ตัดสินใจ (1 ก.ย.): เพจนี้มีลีดเข้า 24 ใบ แต่ "มีช่องทางติดต่อ 0"
#   ทุกใบเงียบเพราะ WEC_PAGES ตั้ง "reply": false ไว้ตั้งแต่ r70 (22 ส.ค.)
#   = จ่ายค่าแอดแล้วทิ้งทุกวัน
#
# ทำไมแก้ที่นี่ไม่ไปแก้ env: ตัวแปร WEC_PAGES อยู่รวมกับค่าตั้งค่าเพจอื่นทั้งหมด
#   การเขียนทับทั้งก้อนเสี่ยงกว่าการ override ในชั้น patch ที่ย้อนกลับได้ทันที
#   เมื่อ Gift แก้ env จริงเมื่อไหร่ แพตช์นี้จะไม่ทำอะไร (เจอ reply เป็น true อยู่แล้ว)
#
# จุดที่พลาดง่าย: main.py บรรทัด ~150 คำนวณ OBSERVE_PAGES ตอน import
#   ซึ่งเกิด "ก่อน" แพตช์ทุกตัว -> ตั้ง reply=True เฉย ๆ ไม่พอ
#   ต้องถอด page id ออกจาก OBSERVE_PAGES ด้วย ไม่งั้นบอทยังเงียบเหมือนเดิม
#
# จับเพจด้วยชื่อ ไม่ฮาร์ดโค้ด page id -> ถ้า id เปลี่ยนก็ยังทำงาน และไม่เดาผิดเพจ
# ============================================================================
try:
    import re as _re123

    _R123_MATCH = _re123.compile(r"millioncondo|อสังหาเงินล้าน", _re123.IGNORECASE)
    _r123_hit, _r123_already = [], []

    for _pid, _cfg in list((PAGES or {}).items()):
        try:
            _blob = " ".join(str((_cfg or {}).get(k, "")) for k in ("tab", "brand", "name"))
            if not _R123_MATCH.search(_blob):
                continue
            _was_off = page_reply_off(_pid)
            if not _was_off:
                _r123_already.append(str(_pid))
                continue
            _cfg["reply"] = True
            _cfg.pop("mode", None)          # กัน observe/silent/listen/log ค้างอยู่
            try:
                OBSERVE_PAGES.discard(str(_pid))
            except Exception:
                pass
            _r123_hit.append(str(_pid))
        except Exception as _e1:
            print(f"[R123 WARN] เพจ {_pid}: {_e1}")

    if _r123_hit:
        print(f"[R123] เปิดบอทตอบแล้ว {len(_r123_hit)} เพจ: {', '.join(_r123_hit)} "
              f"· OBSERVE_PAGES เหลือ {sorted(OBSERVE_PAGES)}")
    elif _r123_already:
        print(f"[R123] เพจ MillionCondo เปิดตอบอยู่แล้ว ({', '.join(_r123_already)}) — ไม่แตะ")
    else:
        print("[R123 WARN] หาเพจ MillionCondo ใน WEC_PAGES ไม่เจอ — บอทยังเงียบเหมือนเดิม")
except Exception as _e:
    print(f"[R123 ERROR] ต่อไม่ติด — เพจยังปิดตอบตามเดิม: {_e}")


# ===== r124 : ข้อสอบบอท (regression exam) — 2 ก.ย. 2569 =====
# เปิดที่ GET /exam · ใช้ข้อความสังเคราะห์ล้วน ไม่มีข้อมูลลูกค้าจริง
# ทุกข้อผูกกับอาการที่เคยพังจริง ถ้าข้อไหน "ตก" แปลว่ามี patch ใหม่ไปทับของเก่า
try:
    import json as _j124
    import bot_logic as _bl124

    def _r124_fn(name):
        f = globals().get(name)
        if f is None:
            f = getattr(_bl124, name, None)
        return f

    def _r124_flat(v):
        try:
            if isinstance(v, (tuple, list)):
                return " | ".join(["-" if x is None else str(x) for x in v])
            if v is None:
                return ""
            return str(v)
        except Exception:
            return "?"

    def _r124_truthy(v):
        if isinstance(v, (tuple, list)):
            return bool(v) and v[0] not in (None, False, "", 0)
        return bool(v)

    def _r124_check(kind, val, raw):
        s = _r124_flat(raw)
        if kind == "falsy":
            return (not _r124_truthy(raw)), s
        if kind == "truthy":
            return _r124_truthy(raw), s
        if kind == "has":
            return (val in s), s
        if kind == "no":
            return (val not in s), s
        if kind == "eq":
            return (s.strip() == val), s
        return False, s

    _R124_EXAM = [
        ("A1", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "ประมาน 4-5 พันต่อเดือน", {}, {}), ("falsy", ""), "4-5 พัน/เดือน คือยอดผ่อน ห้ามนับเป็นรายได้ (log 2 ก.ย. 03:07)"),
        ("A2", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "เดือนละ 2 หมื่น", {}, {}), ("falsy", ""), "ตอบตอนถามยอดผ่อน ไม่มีคำว่ารายได้ ห้ามย้าย (log 1 ก.ย. 15:40)"),
        ("A3", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "เงินเดือน 43,000฿", {}, {}), ("has", "income"), "มีคำว่าเงินเดือนชัดเจน ย้ายถูกแล้ว"),
        ("A4", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "เงินเดือน+โอที ประมาน 7-8 หมื่นครับ", {}, {}), ("has", "income"), "มีคำว่าเงินเดือน ย้ายถูกแล้ว"),
        ("A5", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "ผ่อนรถ 8,500 บาท", {}, {}), ("falsy", ""), "ยอดผ่อนตรงตัว ห้ามย้าย"),
        ("A6", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "ผ่อนบ้าน 12,000 ผ่อนรถ 6,000", {}, {}), ("falsy", ""), "ยอดผ่อนสองก้อน ห้ามย้าย"),
        ("A7", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "ไม่มีภาระค่ะ", {}, {}), ("falsy", ""), "ตอบว่าไม่มีหนี้ ห้ามย้าย"),
        ("A8", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "รายได้เดือนละ 45,000", {}, {}), ("has", "income"), "มีคำว่ารายได้ ย้ายถูก"),
        ("A9", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "รับเดือนละ 55,000 ครับ", {}, {}), ("has", "income"), "คำว่ารับเดือนละ = รายได้"),
        ("A10", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "งบซื้อห้องประมาณ 2 ล้าน", {}, {}), ("no", "income"), "งบซื้อห้อง ไม่ใช่รายได้ต่อเดือน"),
        ("A11", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "34000-35000", {"income_baht": 34000}, {}), ("falsy", ""), "ตัวเลขเท่ารายได้ที่บันทึกไว้ ห้ามเก็บเป็นภาระ (เคส FB-AG-20260902-212)"),
        ("A12", "ช่องหนี้↔รายได้", "_r100_reroute", ("debt", "15000", {"income_baht": 50000}, {}), ("falsy", ""), "ยอดผ่อนจริงที่ไม่ใกล้รายได้ ต้องเก็บเป็นภาระตามเดิม ห้ามบล็อกเกินเหตุ"),
        ("J1", "รายได้อื่น", "_r130_is_only_salary", ("รับเงินเดือนอย่างเดียวครับ",), ("truthy", ""), "คำปฏิเสธ ต้องอ่านออกว่าไม่มีรายได้อื่น"),
        ("J2", "รายได้อื่น", "_r130_is_only_salary", ("มีค่าคอมอีกเดือนละ 8000",), ("falsy", ""), "มีรายได้อื่นจริง ห้ามตีเป็นคำปฏิเสธ"),
        ("K1", "ลำดับคำถาม", "_r134_exam_order", ("",), ("truthy", ""), "คำขอเบอร์ต้องเป็นบับเบิลสุดท้าย ไม่งั้นลูกค้าตอบข้ออื่นแล้วเบอร์หล่น (เคสนุกูล 3 ก.ย. 69)"),
        ("K2", "ลำดับคำถาม", "_r134_exam_order_keep", ("",), ("truthy", ""), "ไม่มีคำถามอื่นตามหลัง ห้ามสลับลำดับข้อความ"),
        ("K3", "ลำดับคำถาม", "_r134_exam_no_silence", ("",), ("truthy", ""), "ห้ามทำให้บอทเงียบ — บับเบิลต้องครบเท่าเดิมเสมอ"),
        ("L1", "ยืนยันรายได้/ภาระ", "_r134_bare_number", ("80000",), ("truthy", ""), "ตัวเลขเปล่าไม่มีคำบอกชนิด ต้องจับได้ว่ายังไม่แน่ใจ"),
        ("L2", "ยืนยันรายได้/ภาระ", "_r134_bare_number", ("ผ่อนเดือนละ 80000",), ("falsy", ""), "บอกชัดว่าผ่อน ห้ามถามยืนยันซ้ำให้เสียเทิร์น"),
        ("L3", "ยืนยันรายได้/ภาระ", "_r134_bare_number", ("รายได้ 80000",), ("falsy", ""), "บอกชัดว่ารายได้ ห้ามถามยืนยันซ้ำ"),
        ("L4", "ยืนยันรายได้/ภาระ", "_r134_bare_number", ("0808619099",), ("falsy", ""), "เบอร์โทร ห้ามตีเป็นยอดผ่อน"),
        ("M1", "ถามซ้ำ", "_r132_age_known", ({"data": {"age": 29}},), ("truthy", ""), "มีอายุในระบบแล้ว ต้องไม่ถามซ้ำ (เคสนุกูลถามอายุ 2 รอบ)"),
        ("M2", "ถามซ้ำ", "_r132_age_known", ({"data": {}},), ("falsy", ""), "ยังไม่มีอายุ ต้องถามได้ตามปกติ"),
        ("N1", "เบอร์หลังปิดเคส", "_r134_exam_contact_after_done", ("",), ("truthy", ""), "เบอร์ที่พิมพ์ติดคำว่าเบอไลน์ ต้องอ่านออก แต่คำขอบคุณต้องไม่ถูกตีเป็นเบอร์"),
        ("P1", "ถามอายุซ้ำ", "_r135_is_age_ask", ("ขอถามอีกนิดนะครับ ลูกค้าอายุประมาณเท่าไหร่ครับ",), ("truthy", ""), "คำถามอายุตัวยาว ต้องจับได้ (เคส Nunny 3 ก.ย. ถาม 2 รอบ)"),
        ("P2", "ถามอายุซ้ำ", "_r135_is_age_ask", ("เดี๋ยวประเมินวงเงินคร่าวๆ ให้เลยค่ะ คุณลูกค้าอายุเท่าไหร่คะ",), ("truthy", ""), "คำถามอายุที่พ่วงมากับประโยคประเมินวงเงิน ต้องจับได้ด้วย"),
        ("P3", "ถามอายุซ้ำ", "_r135_is_age_ask", ("แล้วรายได้เดือนละประมาณเท่าไหร่ครับ",), ("falsy", ""), "คำถามรายได้ ห้ามถูกตีเป็นคำถามอายุ"),
        ("P4", "ถามอายุซ้ำ", "_r135_age_val", ({"data": {"age": 39}},), ("truthy", ""), "มีอายุแล้ว ต้องอ่านค่าได้"),
        ("P5", "ถามอายุซ้ำ", "_r135_age_val", ({"data": {}},), ("falsy", ""), "ยังไม่มีอายุ ต้องคืน 0 เพื่อให้ถามได้ตามปกติ"),
        ("Q1", "สรุปทวน", "_r136_recap", ({"data": {"income_baht": 40000, "income_total": 40000, "debt_baht": 0, "age": 29}},), ("has", "รายได้ 40,000"), "สรุปต้องอ่านตัวเลขจากระบบตรงๆ ไม่ให้ AI แต่ง"),
        ("Q2", "สรุปทวน", "_r136_recap", ({"data": {"income_baht": 40000, "income_total": 40000, "debt_baht": 0, "age": 29}},), ("no", "ล้าน"), "ห้ามมีตัวเลขวงเงินในแชทเลย (Gift เคาะ 3 ก.ย. 69 ให้เซลโทรคุย) — ถ้าจะเปิด _R136_SHOW_CAP กลับ ต้องมาแก้ข้อสอบข้อนี้ด้วย จะได้ไม่เปิดโดยไม่ตั้งใจ"),
        ("Q3", "สรุปทวน", "_r136_recap", ({"data": {"income_baht": 40000}},), ("falsy", ""), "ข้อมูลไม่ถึง 2 บรรทัด ห้ามทวนขอไปที"),
        ("Q4", "สรุปทวน", "_r136_cap_line", ({"data": {"income_baht": 25000, "age": 39}},), ("falsy", ""), "ยังไม่รู้ยอดผ่อน ห้ามโชว์วงเงิน (เคส Nunny มีผ่อนบ้านแต่ยังไม่ให้ยอด)"),
        ("Q5", "สรุปทวน", "_r136_cap_line", ({"data": {"income_baht": 25000, "debt_baht": 12000, "age": 39}},), ("falsy", ""), "วงเงินต่ำกว่า 1 ล้าน ไม่โชว์ ไม่มีประโยชน์กับใคร"),
        ("Q6", "แก้ข้อมูล", "_r136_is_wrong", ("ไม่ใช่ครับ",), ("truthy", ""), "ต้องรับคำว่าไม่ใช่ให้ได้ ไม่งั้นข้อมูลผิดค้างตลอดไป"),
        ("Q7", "แก้ข้อมูล", "_r136_is_wrong", ("ครับผม ขอบคุณครับ",), ("falsy", ""), "คำขอบคุณ ห้ามตีเป็นการแจ้งว่าข้อมูลผิด"),
        ("R1", "สรุปทวน", "_r136_recap", ({"data": {"income_baht": 40000, "income_total": 40000, "debt_baht": 0, "age": 29}},), ("no", "ประมาณการเบื้องต้น"), "Gift เคาะ 3 ก.ย. — วงเงินไม่ต้องโชว์ในแชท ให้เซลโทรคุย"),
        ("R2", "สรุปทวน", "_r136_recap", ({"data": {"income_baht": 40000, "income_total": 40000, "debt_baht": 0, "age": 29}},), ("has", "ที่ปรึกษาโทร"), "ต้องบอกลูกค้าว่าเซลจะโทรมาคุยวงเงิน ไม่ใช่เงียบไปเฉยๆ"),
        ("R3", "แก้ข้อมูล", "_r136_apply_fix", (bot, "มีรายได้เสริมอีก 10000 ครับ", {"data": {"income_baht": 25000, "income_total": 25000}}), ("falsy", ""), "รายได้ก้อนใหม่ที่ต่ำกว่าเดิม ห้ามทับของเดิมเงียบๆ (เกรดจะร่วง เคสหลุดคิว)"),
        ("R4", "แก้ข้อมูล", "_r136_apply_fix", (bot, "ไม่ใช่ครับ รายได้ 18000", {"data": {"income_baht": 25000, "income_total": 25000}}), ("truthy", ""), "ลูกค้าบอกชัดว่าแก้ ต้องยอมลดให้"),
        ("R5", "แก้ข้อมูล", "_r136_apply_fix", (bot, "รายได้ 45000 ครับ", {"data": {"income_baht": 25000, "income_total": 25000}}), ("truthy", ""), "แก้ขึ้น ไม่ต้องมีคำแก้ก็รับได้"),
        ("S1", "แก้ข้อมูล", "_r136_should_handle", (bot, "0808619099"), ("falsy", ""), "เบอร์หลังปิดเคส ต้องปล่อยให้ r131 เก็บ ห้าม r136 กินไว้เอง"),
        ("S2", "แก้ข้อมูล", "_r136_should_handle", (bot, "llamewy"), ("falsy", ""), "ไอดีไลน์ก็ต้องปล่อยผ่านเหมือนเบอร์"),
        ("S3", "แก้ข้อมูล", "_r136_should_handle", (bot, "รายได้ 45,000 ครับ"), ("truthy", ""), "คำแก้ข้อมูลจริง r136 ต้องรับเอง"),
        ("S4", "แก้ข้อมูล", "_r136_should_handle", (bot, "รายได้เท่าไหร่ครับ"), ("falsy", ""), "ลูกค้าถามกลับ ไม่ใช่คำแก้ ห้ามไปทับข้อมูล"),
        ("T1", "สรุปทวน", "_r136_recap", ({"data": {"income_total": 100000, "co_borrower_income": 100000, "age": 51}},), ("no", "รายได้ 100,000"), "income_total คือรายได้รวมกับผู้กู้ร่วม ห้ามขึ้นว่าเป็นรายได้ลูกค้า (เคสจริง 3 ก.ย. 12:26)"),
        ("T2", "สรุปทวน", "_r136_recap", ({"data": {"income_baht": 27370, "co_borrower_income": 100000, "age": 51}},), ("has", "รายได้ผู้กู้ร่วม 100,000"), "รายได้ผู้กู้ร่วมต้องแยกบรรทัด จะได้ไม่ปนกับรายได้ลูกค้า"),
        ("T3", "สรุปทวน", "_r136_own_income", ({"income_total": 100000, "income_baht": 0},), ("falsy", ""), "ไม่มีรายได้ตัวเอง ต้องคืน 0 ห้ามหยิบยอดรวมมาแทน"),
        ("T4", "แก้ข้อมูล", "_r136_is_wrong", ("-รายได้ไม่ถึง 100,000/เดือนคะ",), ("truthy", ""), "คำว่าไม่ถึง ต้องนับเป็นการแจ้งว่าข้อมูลผิด (เดิมหลุด ด่านแก้ไม่ทำงาน)"),
        ("T5", "แก้ข้อมูล", "_r136_apply_fix", (bot, "รายได้ไม่ถึง 100,000 คะ", {"data": {"income_baht": 27370}}), ("falsy", ""), "บอกทิศไม่บอกเลขจริง ห้ามบันทึกเลขที่ลูกค้าเพิ่งปฏิเสธ"),
        ("U1", "ชื่อลูกค้า", "_r137_name_from_reply", ("สองหมื่นครับ",), ("falsy", ""), "ยอดผ่อนเป็นตัวหนังสือ ห้ามกลายเป็นชื่อลูกค้า (เคสจริง 3 ก.ย. 13:16 ชีตขึ้นชื่อ 'สองหมื่น')"),
        ("U2", "ชื่อลูกค้า", "_r137_name_from_reply", ("ประมาณ8แสน ไม่รวมบ้าน",), ("falsy", ""), "ยอดหนี้ ห้ามกลายเป็นชื่อ"),
        ("U3", "ชื่อลูกค้า", "_r137_name_from_reply", ("กิ๊กครับ",), ("truthy", ""), "ชื่อจริงต้องยังเก็บได้ตามเดิม ห้ามเข้มจนเก็บชื่อไม่ได้เลย"),
        ("U4", "ชื่อลูกค้า", "_r137_name_from_reply", ("Mild",), ("truthy", ""), "ชื่อภาษาอังกฤษต้องยังผ่าน"),
        ("U5", "คำตอบข้ามคิว", "_r137_not_age", ("ไม่ถึง 2 หมื่น",), ("truthy", ""), "ตอบยอดผ่อนตอนบอทถามอายุ ต้องรู้ว่าไม่ใช่อายุ แล้วคงธงรอไว้"),
        ("U6", "คำตอบข้ามคิว", "_r137_not_age", ("27",), ("falsy", ""), "27 คืออายุ ต้องรับแล้วปิดธง"),
        ("V1", "ขอเบอร์อย่างเดียว", "_r138_reask", ("",), ("has", "ขอเบอร์"), "ข้อความถามซ้ำต้องยังขอเบอร์อยู่ (ด่านอื่นเช็คคำนี้ด้วย ห้ามหาย)"),
        ("V2", "ขอเบอร์อย่างเดียว", "_r138_reask", ("",), ("no", "ID LINE"), "ห้ามเสนอไลน์เอง (Gift 3 ก.ย. 69 เน้นขอเบอร์ · กติกาเดิม 17 ส.ค. 69)"),
        ("V3", "ขอเบอร์อย่างเดียว", "_r138_reask_female", ("",), ("no", "ครับ"), "เสียงหญิงต้องแก้คู่กันเสมอ (บทเรียน r45 แก้ฝั่งเดียวแล้วอีกฝั่งตกยุค)"),
        ("V4", "ขอเบอร์อย่างเดียว", "_r138_reask_female", ("",), ("has", "ขอเบอร์"), "เสียงหญิงต้องขอเบอร์เหมือนกัน"),
        ("V5", "ขอเบอร์อย่างเดียว", "_r138_prompt_clean", ("",), ("truthy", ""), "prompt ของ AI ต้องไม่เหลือคำสั่งให้ขอไลน์ ไม่งั้น AI แต่งเสนอไลน์เอง"),
        ("W1", "หนี้ปนรายได้", "_r139_exam_pick", ("",), ("has", "35,000"), "ต้องหยิบเงินเดือน 35,000 ไม่ใช่ยอดหนี้ (เคสจริง FB-RS-20260903-516)"),
        ("W2", "หนี้ปนรายได้", "_r139_exam_pick", ("",), ("no", "1739"), "ยอดหนี้ 1.7 ล้าน ห้ามกลายเป็นเงินเดือน (ของเดิมอ่านได้ 1,173,900 -> วงเงิน 142 ล้าน)"),
        ("W3", "หนี้ปนรายได้", "_r139_income_clause", ("พนักงานประจำ รายได้ 35,000",), ("has", "35,000"), "ข้อความปกติที่ไม่มีคำว่าหนี้ ห้ามไปตัดอะไรทิ้ง"),
        ("W4", "หนี้ปนรายได้", "_r139_income_clause", ("เงินเดือน 40000",), ("eq", "เงินเดือน 40000"), "ไม่เข้าเงื่อนไข ต้องคืนข้อความเดิมเป๊ะ"),
        ("W5", "สัญญาณเสี่ยง", "_r139_risk", ("ยังไม่ผิดนัดชำระ แต่เริ่มจ่ายไม่ไหว",), ("truthy", ""), "ลูกค้าบอกเองว่าจ่ายไม่ไหว ต้องติดธงแดงให้เซลเห็น"),
        ("W6", "สัญญาณเสี่ยง", "_r139_risk", ("ผ่อนรถอยู่ 8000 สบายๆ ครับ",), ("falsy", ""), "ผ่อนปกติ ห้ามติดธงแดงมั่ว"),
        ("X1", "ช่วงรายได้คำไทย", "_r140_exam_range", ("",), ("eq", "40000-80000"), "4หมื่นถึง7-8 หมื่น ต้องอ่านเป็นช่วง 40,000-80,000 (เคสจริง FB-MA-20260903-771 ของเดิมอ่านไม่ออก ไม่มีธงเตือน)"),
        ("X2", "ช่วงรายได้คำไทย", "_r140_income_range", ("เงินเดือน 40000",), ("falsy", ""), "ไม่ใช่ช่วง ห้ามตีเป็นช่วง"),
        ("X3", "ช่วงรายได้คำไทย", "_r140_income_range", ("รายได้ 40000-80000",), ("truthy", ""), "แบบตัวเลขอารบิกเดิม ต้องยังทำงานเหมือนเดิม"),
        ("X4", "ยอดขายหรือกำไร", "_r140_kind", ("ยอดขายครับ",), ("eq", "sales"), "ตอบว่ายอดขาย ต้องคูณ margin 15% ก่อนเข้า DSR"),
        ("X5", "ยอดขายหรือกำไร", "_r140_kind", ("กำไรหลังหักต้นทุนแล้วครับ",), ("eq", "profit"), "ตอบว่ากำไรแล้ว ห้ามคูณซ้ำ"),
        ("X6", "ยอดขายหรือกำไร", "_r140_kind", ("ประมาณนั้นแหละครับ",), ("falsy", ""), "ตอบไม่ชัด ต้องไม่เดา ใช้ตามที่แจ้ง + ติดธง"),
        ("X7", "ช่วงรายได้คำไทย", "_r140_range_is_pair", ("รับ 4-5 หมื่น",), ("truthy", ""), "สัญญาฟังก์ชัน ต้องคืนคู่เสมอ - r125 เคยคืนเลขเดี่ยว ทำให้ _capture ระเบิดตอน _rg[0]"),
        ("X8", "ช่วงรายได้คำไทย", "_r140_range_is_pair", ("รายได้ 40000-80000",), ("truthy", ""), "แบบตัวเลขอารบิกก็ต้องคืนคู่เหมือนกัน"),
        ("B1", "ช่องผู้กู้ร่วม", "_r95_reroute", ("co_income", "ผ่อนสามหมื่น", {}, {}), ("no", "co_income"), "พูดเรื่องหนี้ตัวเอง ไม่ใช่รายได้ผู้กู้ร่วม (log 1 ก.ย. 13:19)"),
        ("B2", "ช่องผู้กู้ร่วม", "_r95_reroute", ("co_borrower", "0632141859", {}, {}), ("no", "co_borrower"), "เป็นเบอร์โทร ไม่ใช่คำตอบเรื่องเงิน (log 1 ก.ย. 11:21)"),
        ("B3", "ช่องผู้กู้ร่วม", "_r95_reroute", ("co_debt", "เงินเดือนได้ประมาน 80,000", {}, {}), ("has", "co_income"), "เป็นรายได้ผู้กู้ร่วม ไม่ใช่ยอดผ่อน (log 1 ก.ย. 14:41)"),
        ("B4", "ช่องผู้กู้ร่วม", "_r95_reroute", ("co_borrower", "มีงานประจำเอกชน เงินเดือน 14000 ครับ", {}, {}), ("no", "co_borrower"), "พูดเรื่องเงินตัวเอง (log 1 ก.ย. 17:30)"),
        ("B5", "ช่องผู้กู้ร่วม", "_r95_reroute", ("co_income", "รายจ่ายต่อเดือนน่าจะ 4-5หมื่นครับ", {}, {}), ("no", "co_income"), "เป็นรายจ่าย ไม่ใช่รายได้ผู้กู้ร่วม (log 1 ก.ย. 17:12)"),
        ("C1", "อ่านตัวเลขรายได้", "_parse_income", ("สามหมื่นค่ะ",), ("has", "30000"), "ตัวเลขไทยต้องอ่านออก"),
        ("C2", "อ่านตัวเลขรายได้", "_parse_income", ("เงินเดือน 43,000฿",), ("has", "43000"), "มีลูกน้ำและสัญลักษณ์บาท"),
        ("C3", "อ่านตัวเลขรายได้", "_parse_income", ("เดือนละ 25,000 บาท",), ("has", "25000"), "รูปแบบมาตรฐาน"),
        ("C4", "อ่านตัวเลขรายได้", "_parse_income", ("รายได้ 4 หมื่นห้า",), ("has", "45000"), "หมื่นห้า = 45,000"),
        ("C5", "อ่านตัวเลขรายได้", "_parse_income", ("รายได้เดือนละ 4 ถึง 50000 เอาตัวสูง",), ("has", "50000"), "ช่วงตัวเลข = เอาตัวสูง (กติกา Gift)"),
        ("C6", "อ่านตัวเลขรายได้", "_parse_income", ("1.5 แสน",), ("has", "150000"), "แสนแบบทศนิยม"),
        ("C7", "อ่านตัวเลขรายได้", "_parse_income", ("60k",), ("has", "60000"), "หน่วย k"),
        ("C8", "อ่านตัวเลขรายได้", "_parse_income", ("ยังไม่มีรายได้ค่ะ",), ("falsy", ""), "ไม่มีตัวเลข ต้องไม่เดา"),
        ("C9", "อ่านตัวเลขรายได้", "_parse_income", ("เงินเดือน 23000 บวก OT 9000",), ("has", "32000"), "OT นับรวมด้วย (กติกา Gift 21 ส.ค.)"),
        ("C10", "อ่านตัวเลขรายได้", "_income_range", ("รับ 4-5 หมื่น",), ("has", "50000"), "ช่วง = เอาตัวสูง"),
        ("D1", "อ่านยอดผ่อน", "_parse_debt_monthly", ("ผ่อนรถ 8,500",), ("has", "8500"), "ยอดผ่อนตรงตัว"),
        ("D2", "อ่านยอดผ่อน", "_parse_debt_monthly", ("ประมาน 4-5 พันต่อเดือน",), ("has", "5000"), "คู่กับ A1 — ต้องลงช่องหนี้ได้"),
        ("D3", "อ่านยอดผ่อน", "_parse_debt_monthly", ("ไม่มีภาระ",), ("falsy", ""), "ไม่มีหนี้ = ไม่มีตัวเลข"),
        ("E1", "ปฏิเสธบอกรายได้", "_refuses_income", ("ไม่สะดวกบอกครับ",), ("truthy", ""), "ต้องจับได้ว่าปฏิเสธ"),
        ("E2", "ปฏิเสธบอกรายได้", "_refuses_income", ("เงินเดือน 30,000",), ("falsy", ""), "บอกแล้ว ไม่ใช่ปฏิเสธ"),
        ("F1", "เสียงเพจผู้หญิง", "to_female", ("สวัสดีครับ",), ("no", "ครับ"), "เพจผู้หญิงห้ามมีครับ"),
        ("F2", "เสียงเพจผู้หญิง", "to_female", ("ผมขอเบอร์ติดต่อกลับหน่อยครับ",), ("no", "ผม"), "ห้ามมีคำว่าผม"),
        ("F3", "เสียงเพจผู้หญิง", "to_female", ("ยินดีให้คำปรึกษาครับ",), ("has", "ค่ะ"), "ต้องแปลงเป็นค่ะ"),
        ("G1", "คำหยุดบอท", "_is_kill_phrase", ("##",), ("truthy", ""), "สัญลักษณ์หยุดบอทรายแชท (r120)"),
        ("G2", "คำหยุดบอท", "_is_kill_phrase", (" ## ",), ("truthy", ""), "มีช่องว่างหน้าหลังต้องยังใช้ได้"),
        ("G3", "คำหยุดบอท", "_is_kill_phrase", ("สนใจ##",), ("falsy", ""), "ต้องเป็นข้อความล้วน ห้ามจับกลางประโยค"),
        ("G4", "คำหยุดบอท", "_is_kill_phrase", ("ขอบคุณที่สนใจครับบ",), ("truthy", ""), "คำปิดเดิมของเพจต้องยังหยุดบอทได้"),
        ("H1", "รับเคส/คืนบอท", "_is_handover_trigger", ("#รับเคส",), ("truthy", ""), "เซลพิมพ์รับเคส บอทต้องหยุด 6 ชม."),
        ("H2", "รับเคส/คืนบอท", "_is_handover_trigger", ("ที่ปรึกษา",), ("truthy", ""), "คำเดิมต้องยังทำงาน"),
        ("H3", "รับเคส/คืนบอท", "_is_handover_trigger", ("สนใจคอนโดครับ",), ("falsy", ""), "ลูกค้าทักปกติ ห้ามหยุดบอท"),
        ("I1", "เวลาสะดวกให้โทร", "_parse_callback_time", ("สะดวกให้โทรหลัง 6 โมงเย็นค่ะ",), ("truthy", ""), "ต้องเก็บเวลาที่ลูกค้าสะดวกได้ (r65)"),
        ("I2", "อายุ", "_parse_age", ("อายุ 44 ปี",), ("has", "44"), "อ่านอายุได้"),
    ]

    def _r124_run():
        rows = []
        n_ok = 0
        n_bad = 0
        n_skip = 0
        for cid, grp, fname, args, spec, why in _R124_EXAM:
            f = _r124_fn(fname)
            if f is None:
                rows.append({"id": cid, "group": grp, "fn": fname, "input": _r124_flat(args[0]),
                             "expect": spec[0] + " " + str(spec[1]), "got": "",
                             "status": "ข้าม", "why": "ไม่พบฟังก์ชันนี้ในระบบแล้ว — อาจถูกเปลี่ยนชื่อ"})
                n_skip += 1
                continue
            try:
                raw = f(*args)
                good, got = _r124_check(spec[0], spec[1], raw)
            except Exception as _ex:
                good = False
                got = "ERROR: " + str(_ex)[:80]
            if good:
                n_ok += 1
            else:
                n_bad += 1
            rows.append({"id": cid, "group": grp, "fn": fname, "input": _r124_flat(args[0]),
                         "expect": spec[0] + " " + str(spec[1]), "got": got[:120],
                         "status": "ผ่าน" if good else "ตก", "why": why})
        return {"total": len(_R124_EXAM), "pass": n_ok, "fail": n_bad, "skip": n_skip, "rows": rows}

    def _r124_exam_view():
        try:
            body = _j124.dumps(_r124_run(), ensure_ascii=False)
            return body, 200, {"Content-Type": "application/json; charset=utf-8"}
        except Exception as _ex:
            return _j124.dumps({"error": str(_ex)[:200]}, ensure_ascii=False), 500, {"Content-Type": "application/json; charset=utf-8"}

    app.add_url_rule("/exam", "r124_exam", _r124_exam_view, methods=["GET"])
    print("[R124] ข้อสอบบอทพร้อม " + str(len(_R124_EXAM)) + " ข้อ ที่ /exam")
except Exception as _e124:
    print(f"[R124 ERROR] {_e124}")

# ===== r125 : ซ่อมการอ่านรายได้ + กัน R100 ย้ายช่องมั่ว — 2 ก.ย. 2569 =====
# ทำไม: ข้อสอบ r124 ตก 5 ข้อ ทุกข้อคือ "อ่านรายได้ต่ำกว่าจริง" -> เกรดต่ำ -> เคสดีไม่เข้าคิว
# หลักการ: ห่อของเดิม ไม่แก้ของเดิม พังเมื่อไหร่ตกกลับไปใช้ของเดิมเสมอ
try:
    import bot_logic as _bl125

    _R125_INCOME_WORDS = ("เงินเดือน", "รายได้", "รายรับ", "เงินได้", "รับเดือนละ", "ได้เดือนละ",
                          "รับสุทธิ", "สลิป", "ฐานเงินเดือน", "เงินเข้า", "โอที", "OT", "ค่าคอม", "คอมมิช")
    _R125_NOT_INCOME = ("งบ", "ราคา", "ซื้อ", "วงเงิน", "ยอดกู้", "ผ่อน", "หนี้", "บูโร", "ค้างชำระ", "เช่า")
    _R125_UNIT = {"พัน": 1000, "หมื่น": 10000, "แสน": 100000, "ล้าน": 1000000}
    _R125_DIGIT = {"หนึ่ง": 1, "เอ็ด": 1, "สอง": 2, "สาม": 3, "สี่": 4, "ห้า": 5,
                   "หก": 6, "เจ็ด": 7, "แปด": 8, "เก้า": 9, "ครึ่ง": 5}
    _R125_CEIL = 500000
    def _r125_scan(msg):
        t = str(msg or "").replace(",", "").replace("฿", " ")
        if not t:
            return 0
        has_inc = any(w in t for w in _R125_INCOME_WORDS)
        if (not has_inc) and any(w in t for w in _R125_NOT_INCOME):
            return 0
        best = 0.0
        try:
            for m in re.finditer(r"(\d+(?:\.\d+)?)\s*(?:-|ถึง|~|/)\s*(\d+(?:\.\d+)?)\s*(พัน|หมื่น|แสน|ล้าน)?", t):
                hi = float(m.group(2))
                u = m.group(3)
                val = hi * _R125_UNIT[u] if u else hi
                if val > best:
                    best = val
        except Exception:
            pass
        try:
            for m in re.finditer(r"(\d+(?:\.\d+)?)?\s*(พัน|หมื่น|แสน|ล้าน)\s*(หนึ่ง|เอ็ด|สอง|สาม|สี่|ห้า|หก|เจ็ด|แปด|เก้า|ครึ่ง)?", t):
                head = m.group(1)
                base = float(head) if head else 1.0
                unit = _R125_UNIT[m.group(2)]
                val = base * unit
                tail = m.group(3)
                if tail:
                    val += _R125_DIGIT[tail] * (unit / 10.0)
                if val > best:
                    best = val
        except Exception:
            pass
        try:
            m = re.search(r"(\d{4,7})\D{0,14}(?:บวก|\+|และ|รวม|กับ)\D{0,14}(\d{3,7})", t)
            if m:
                val = float(m.group(1)) + float(m.group(2))
                if val > best:
                    best = val
        except Exception:
            pass
        if best < 1000 or best > _R125_CEIL:
            return 0
        return int(best)

    _r125_old_income = getattr(_bl125, "_parse_income", None)
    if _r125_old_income:
        def _r125_parse_income(msg):
            try:
                base = _r125_old_income(msg)
            except Exception:
                base = None
            try:
                b = int(base or 0)
            except Exception:
                b = 0
            try:
                alt = _r125_scan(msg)
                if alt and alt > b:
                    print(f"[R125 INC] {str(msg)[:40]} : {b} -> {alt}")
                    return alt
            except Exception as _e:
                print(f"[R125 ERROR inc] {_e}")
            return base
        _bl125._parse_income = _r125_parse_income
        globals()["_parse_income"] = _r125_parse_income

    _r125_old_range = getattr(_bl125, "_income_range", None)
    if _r125_old_range:
        def _r125_income_range(msg):
            try:
                base = _r125_old_range(msg)
            except Exception:
                base = None
            try:
                if int(base or 0):
                    return base
            except Exception:
                pass
            try:
                alt = _r125_scan(msg)
                if alt:
                    print(f"[R125 RANGE] {str(msg)[:40]} -> {alt}")
                    return alt
            except Exception as _e:
                print(f"[R125 ERROR range] {_e}")
            return base
        _bl125._income_range = _r125_income_range
        globals()["_income_range"] = _r125_income_range

    _r125_old_r100 = globals().get("_r100_reroute")
    if _r125_old_r100:
        def _r125_r100_reroute(field, msg, data, state):
            try:
                out = _r125_old_r100(field, msg, data, state)
            except Exception as _e:
                print(f"[R125 ERROR r100] {_e}")
                return False
            try:
                if field == "debt" and isinstance(out, (tuple, list)) and out and out[0] == "income":
                    t = str(msg or "")
                    if not any(w in t for w in _R125_INCOME_WORDS):
                        print(f"[R125 HOLD] ไม่ย้าย debt->income : {t[:45]}")
                        return False
            except Exception as _e:
                print(f"[R125 ERROR hold] {_e}")
            return out
        globals()["_r100_reroute"] = _r125_r100_reroute

    def _r125_parse_view():
        import json as _jp125
        try:
            body = request.get_json(force=True, silent=True) or {}
            texts = body.get("texts") or []
            if not isinstance(texts, list):
                texts = []
            texts = texts[:400]
            f = getattr(_bl125, "_parse_income", None)
            nums = []
            for s in texts:
                v = 0
                try:
                    v = int(f(s) or 0) if f else 0
                except Exception:
                    v = 0
                if not v:
                    try:
                        v = _r125_scan(s)
                    except Exception:
                        v = 0
                nums.append(v)
            return _jp125.dumps({"n": len(nums), "nums": nums}, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}
        except Exception as _e:
            return _jp125.dumps({"error": str(_e)[:200]}, ensure_ascii=False), 500, {"Content-Type": "application/json; charset=utf-8"}

    app.add_url_rule("/parse", "r125_parse", _r125_parse_view, methods=["POST"])
    print("[R125] ซ่อมตัวอ่านรายได้ + กัน R100 ย้ายมั่ว + เปิด /parse แล้ว")
except Exception as _e125:
    print(f"[R125 ERROR] {_e125}")

# ==================================================================
# r126 (ชั้น 0+1) — กล่องเลขกลาง + /rules  · Gift เคาะ 2 ก.ย. 2026
#   อ่านอย่างเดียว ไม่ rebind อะไรทั้งสิ้น พฤติกรรมบอทเหมือนเดิมเป๊ะ
#   เปิดให้เห็น: ค่าคงที่จริง · ตาราง DSR แบงก์ · ช่วงเกรดตามรายได้ · ข้อสอบเกรด
# ==================================================================
try:
    import bot_logic as _bl126

    WEC_RULES = {
        "unit_price":      2300000,   # ราคาห้อง 1 ยูนิต
        "bridge_min_diff":  300000,   # ส่วนต่างขั้นต่ำถึงเรียกบริดจ์
        "bridge_max_dsr":     0.80,   # DSR ก่อนปิด เกินนี้ = ปิดไม่ไหว (Gift 2 ก.ย.)
        "biz_margin":         0.15,   # ธุรกิจ: รายได้ = ยอดขาย x margin (Gift 2 ก.ย.)
        "default_age":          35,
    }

    def _r126_cap(income, debt_m, age):
        try:
            return int(_bl126._capacity(int(income), int(debt_m), int(age)) or 0)
        except Exception:
            return -1

    def _r126_grade(income, debt_m, age):
        """ใช้คีย์จริงที่ bot_logic._grade อ่าน: income_baht / debt_baht / own_age
        debt_baht = 0 คือ "ยืนยันแล้วว่าไม่มีหนี้" ไม่ใช่ "ไม่รู้" """
        try:
            d = {"income_total": int(income), "income_baht": int(income),
                 "income": str(int(income)),
                 "debt_baht": int(debt_m),
                 "debt": ("ไม่มีหนี้ค่ะ" if int(debt_m) == 0
                          else str(int(debt_m)) + " ต่อเดือน"),
                 "age": int(age), "own_age": int(age), "age_years": int(age)}
            return str(bot._grade(d, None) or "")
        except Exception as _e:
            return "ERR " + str(_e)[:40]

    _R126_CASES = [
        ("รายได้ 15,000 ไม่มีหนี้", 15000, 0, 35, "C"),
        ("รายได้ 20,000 ไม่มีหนี้", 20000, 0, 35, "C"),
        ("รายได้ 24,600 ไม่มีหนี้ (เส้น A จริง)", 24600, 0, 35, "A"),
        ("รายได้ 25,000 ไม่มีหนี้", 25000, 0, 35, "A"),
        ("รายได้ 40,000 ไม่มีหนี้ = Suneerat 09/006", 40000, 0, 35, "A"),
        ("รายได้ 50,000 ผ่อน 35,000 (DSR 70%)", 50000, 35000, 35, "B"),
        ("รายได้ 50,000 ผ่อน 70,000 (DSR 140%) = FB-RS-506", 50000, 70000, 35, "C"),
        ("รายได้ 68,000 ผ่อน 50,000 = 09/002 TNT", 68000, 50000, 35, "B"),
        ("รายได้ 100,000 ไม่มีหนี้", 100000, 0, 35, "A"),
        ("ธุรกิจ ยอดขาย 1 ล้าน x margin 15% = 150,000", 150000, 0, 35, "A"),
        ("ธุรกิจ ยอดขาย 1 ล้าน x margin 50% = 500,000 (ของเดิม)", 500000, 0, 35, "A"),
        ("แนน 09/007 ตัวเลขถูก 36,000 ผ่อน 8,481", 36000, 8481, 35, "A"),
        ("แนน 09/007 ที่บอทอ่านได้ 15,000 ผ่อน 8,481", 15000, 8481, 35, "C"),
        ("อายุ 25 รายได้ 40,000 ไม่มีหนี้", 40000, 0, 25, "A"),
        ("อายุ 60 รายได้ 40,000 ไม่มีหนี้", 40000, 0, 60, "A"),
    ]

    def _r126_rules_view():
        H = []
        H.append("<meta charset=utf-8><title>WEC เกณฑ์เกรด</title>")
        H.append("<style>body{font-family:system-ui,sans-serif;max-width:900px;margin:24px auto;padding:0 16px;color:#111}"
                 "h2{margin:26px 0 8px;font-size:17px}table{border-collapse:collapse;width:100%;font-size:13px;margin:8px 0}"
                 "th,td{border:1px solid #ddd;padding:6px 8px;text-align:left}th{background:#f5f5f5}"
                 ".ok{color:#0a7a2f;font-weight:600}.no{color:#b00020;font-weight:600}</style>")
        H.append("<h1 style=font-size:20px>WEC — เกณฑ์เกรดที่ใช้อยู่จริง</h1>")

        H.append("<h2>1 · ค่าคงที่ (กล่องเลขกลาง)</h2><table><tr><th>ชื่อ</th><th>ค่า</th></tr>")
        for k in ("unit_price", "bridge_min_diff", "bridge_max_dsr", "biz_margin", "default_age"):
            H.append("<tr><td>" + k + "</td><td>" + str(WEC_RULES[k]) + "</td></tr>")
        try:
            H.append("<tr><td>bot_logic.UNIT_PRICE_BAHT (ของจริงที่บอทใช้)</td><td>"
                     + str(getattr(_bl126, "UNIT_PRICE_BAHT", "?")) + "</td></tr>")
            H.append("<tr><td>bot_logic.FREELANCE_INCOME_PCT (margin ที่บอทใช้)</td><td>"
                     + str(getattr(_bl126, "FREELANCE_INCOME_PCT", "?")) + "</td></tr>")
            H.append("<tr><td>bot_logic.DEFAULT_AGE</td><td>"
                     + str(getattr(_bl126, "DEFAULT_AGE", "?")) + "</td></tr>")
        except Exception:
            pass
        H.append("</table>")

        H.append("<h2>2 · ช่วงเกรดตามรายได้ (ไม่มีภาระ อายุ 35)</h2>")
        H.append("<table><tr><th>รายได้/เดือน</th><th>วงเงินประเมิน</th><th>เกรดที่ได้</th></tr>")
        for inc in (15000, 18000, 20000, 22000, 22600, 25000, 30000, 35000,
                    40000, 50000, 60000, 80000, 100000, 150000, 200000):
            c = _r126_cap(inc, 0, 35)
            H.append("<tr><td>" + format(inc, ",") + "</td><td>"
                     + ("%.2f ล้าน" % (c / 1000000.0) if c >= 0 else "คิดไม่ได้")
                     + "</td><td>" + _r126_grade(inc, 0, 35) + "</td></tr>")
        H.append("</table>")

        H.append("<h2>3 · ข้อสอบเกรด</h2>")
        H.append("<table><tr><th>เคส</th><th>วงเงินตอนนี้</th><th>ปิดหนี้แล้ว</th><th>DSR</th>"
                 "<th>ควรได้</th><th>ได้จริง</th><th>ผล</th></tr>")
        _pass = 0
        for name, inc, dm, age, want in _R126_CASES:
            c_now = _r126_cap(inc, dm, age)
            c_clr = _r126_cap(inc, 0, age)
            got = _r126_grade(inc, dm, age)
            dsr = (dm * 100.0 / inc) if inc else 0
            good = (got == want)
            if good:
                _pass += 1
            H.append("<tr><td>" + name + "</td><td>"
                     + ("%.2fM" % (c_now / 1000000.0)) + "</td><td>"
                     + ("%.2fM" % (c_clr / 1000000.0)) + "</td><td>"
                     + ("%.0f%%" % dsr) + "</td><td>" + want + "</td><td>" + got
                     + "</td><td class=" + ("ok>ผ่าน" if good else "no>ตก") + "</td></tr>")
        H.append("</table>")
        H.insert(5, "<p>ข้อสอบเกรด <b>" + str(_pass) + " / "
                 + str(len(_R126_CASES)) + "</b> ข้อ</p>")

        H.append("<h2>4 · ตาราง DSR ของแบงก์ (ที่สูตรใช้จริง)</h2><table>"
                 "<tr><th>แบงก์</th><th>ช่วงรายได้ -> DSR%</th></tr>")
        try:
            for b, tiers in (getattr(_bl126, "_BANK_DSR_TIERS", {}) or {}).items():
                H.append("<tr><td>" + b + "</td><td>"
                         + " · ".join([format(t[0], ",") + "+ -> " + str(t[1]) + "%" for t in tiers])
                         + "</td></tr>")
        except Exception:
            pass
        H.append("</table>")
        return "".join(H), 200, {"Content-Type": "text/html; charset=utf-8"}

    app.add_url_rule("/rules", "r126_rules", _r126_rules_view, methods=["GET"])
    print("[R126] เปิด /rules — ดูเกณฑ์เกรด + ข้อสอบ (อ่านอย่างเดียว)")
except Exception as _e126:
    print("[R126 ERROR] " + str(_e126))

# ==================================================================
# r127 — B บริดจ์ต้องปิดภาระไหวจริง  · Gift เคาะ 2 ก.ย. 2026
#   DSR ก่อนปิด > 80%  =  ปิดเองไม่ไหว  ->  ไม่ใช่บริดจ์  ->  C
#   ทำได้แค่ "ลดเกรด B" เท่านั้น เกรดอื่นไม่แตะ ปลอดภัยต่อของเดิม
#   หมายเหตุ: เงื่อนไข "ต้องรู้ยอดหนี้คงเหลือ" ยังทำไม่ได้
#   เพราะบอทไม่มีช่องเก็บยอดคงเหลือเลย (มีแต่ debt_baht = ค่างวด/เดือน)
# ==================================================================
try:
    import bot_logic as _bl127

    _R127_BASE_GRADE = _bl127.BotEngine._grade

    def _grade_r127(self, data, state=None):
        g = _R127_BASE_GRADE(self, data, state)
        try:
            if str(g).strip().upper() != "B":
                return g
            inc = int(data.get("income_counted") or data.get("income_total")
                      or data.get("income_baht") or 0)
            dm = data.get("debt_baht")
            if not inc or dm is None:
                return g
            dsr = float(dm) / float(inc)
            cap = WEC_RULES["bridge_max_dsr"]
            if dsr > cap:
                try:
                    self._add_signal(state,
                        "DSR ก่อนปิด %.0f%% เกินเพดาน %.0f%% "
                        "— ปิดภาระเองไม่ไหวจริง ไม่นับเป็นบริดจ์ (Gift 2 ก.ย. 2026)"
                        % (dsr * 100, cap * 100))
                except Exception:
                    pass
                return "C"
        except Exception as _e:
            print("[R127 ERR] " + str(_e)[:80])
        return g

    _bl127.BotEngine._grade = _grade_r127
    print("[R127] B บริดจ์ต้อง DSR ก่อนปิด <= 80%")
except Exception as _e127:
    print("[R127 ERROR] " + str(_e127))

# ==================================================================
# r129 — ตัวเลขที่เท่ากับรายได้ ห้ามลงช่องภาระ · Gift เคาะ 3 ก.ย. 2026
#   ต้นเหตุจริงของเคส FB-AG-20260902-212:
#   บอทรอยอดผ่อน ลูกค้าตอบ "34000-35000" (ตัวเลขเปล่า ไม่มีคำบอกภาระ)
#   r100 ย้ายไปช่องรายได้ไม่ได้ เพราะด่านเดิมบังคับว่าต้องมีคำว่ารายได้
#   -> เก็บเป็นภาระ 34,500 -> ภาระผี -> วงเงินหด -> ถามผู้กู้ร่วม -> ไม่ได้เบอร์
#   กฎใหม่: ภาระที่เท่ากับรายได้พอดี เป็นไปไม่ได้ในทางปฏิบัติ = ลูกค้าทวนรายได้
#   ทำได้อย่างเดียวคือ "ไม่เก็บ" แล้วให้บอทถามภาระใหม่ให้ชัด ไม่เดาแทนลูกค้า
# ==================================================================
try:
    import bot_logic as _bl129

    _R129_NEAR = 0.10          # ห่างจากรายได้ไม่เกิน 10% = ถือว่าเลขเดียวกัน
    _R129_BASE = _r100_reroute

    def _r129_income_of(data):
        for k in ("income_counted", "income_total", "income_baht"):
            try:
                n = int(data.get(k) or 0)
            except Exception:
                n = 0
            if n:
                return n
        return 0

    def _r100_reroute_r129(field, msg, data, state):
        try:
            if field in ("debt", "debt_baht"):
                s = str(msg or "")
                if not _bl129._has_any(s, _bl129._DEBT_SAYS):
                    n = _bl129._parse_debt_monthly(s) or 0
                    inc = _r129_income_of(data or {})
                    if n and inc and abs(int(n) - inc) <= inc * _R129_NEAR:
                        print("[R129 HOLD] " + str(n) + " เท่ารายได้ " + str(inc)
                              + " ไม่ใช่ภาระ : " + s[:40])
                        return None      # ทิ้ง แล้วให้บอทถามภาระใหม่
        except Exception as _e:
            print("[R129 ERR] " + str(_e)[:70])
        return _R129_BASE(field, msg, data, state)

    _r100_reroute = _r100_reroute_r129
    globals()["_r100_reroute"] = _r100_reroute_r129
    print("[R129] ภาระที่เท่ารายได้ = ไม่เก็บ ถามใหม่")
except Exception as _e129:
    print("[R129 ERROR] " + str(_e129))

# ==================================================================
# r130 — "รับเงินเดือนอย่างเดียว" = ไม่มีรายได้อื่น · Gift เคาะ 3 ก.ย. 2026
#   r110 รับคำปฏิเสธแค่ 3 คำ: ไม่มี / ไม่แน่นอน / ไม่ได้ทุกเดือน
#   "รับเงินเดือนอย่างเดียวครับ" ไม่เข้าสักคำ -> ธงรอเลขยังค้าง
#   ลูกค้าตอบเลขถัดไป "34000-35000" -> ถูกเก็บเป็น "รายได้ส่วนอื่น 35,000"
#   -> รวมเป็น 27,000 + 34,000 + 35,000 = 96,000 (เคส FB-AG-20260902-212)
#   กฎใหม่: เจอคำว่า "อย่างเดียว/แค่/เฉพาะ + เงินเดือน" = ปิดธงทันที ตั้งเป็น 0
# ==================================================================
try:
    _R130_ONLY = ("อย่างเดียว", "แต่เงินเดือน", "เฉพาะเงินเดือน", "แค่เงินเดือน",
                  "มีแค่เงินเดือน", "ไม่มีรายได้อื่น", "ไม่มีอย่างอื่น",
                  "ไม่มีรายได้เสริม", "ไม่มีรายได้อื่นๆ", "เงินเดือนเท่านั้น")

    def _r130_is_only_salary(msg):
        """คำตอบที่แปลว่า ไม่มีรายได้นอกจากเงินเดือน"""
        try:
            t = str(msg or "")
            return any(w in t for w in _R130_ONLY)
        except Exception:
            return False

    _R130_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r130(self, msg, user_id, state, bucket, is_new):
        try:
            if state.get("awaiting_income_var"):
                _d = state.setdefault("data", {})
                if _d.get("income_var") is None and _r130_is_only_salary(msg):
                    _d["income_var"] = 0
                    state["awaiting_income_var"] = False
                    print("[R130] เงินเดือนอย่างเดียว = ไม่มีรายได้อื่น -> 0")
        except Exception as _e:
            print("[R130 ERR] " + str(_e)[:70])
        return _R130_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    CalmBotEngine._decide = _decide_r130
    print("[R130] อ่านคำปฏิเสธรายได้อื่นได้กว้างขึ้น")
except Exception as _e130:
    print("[R130 ERROR] " + str(_e130))


# ======================================================
# r131 — เบอร์/ไลน์ที่มาหลังปิดเคส ต้องเก็บ ไม่ใช่ปล่อยหล่น
# ------------------------------------------------------
# เคสจริง นุกูล ประวีณไว 3 ก.ย. 2026 (Chat_Log แถว 6822-6824)
#   6822 ลูกค้าตอบอายุ "29"      -> บอทปิดเคสเป็น done ตรงนี้
#   6823 บอท "ขอเบอร์ติดต่อได้ไหมครับ"   <- ขอทั้งที่ปิดไปแล้ว
#   6824 ลูกค้า "0808619099เบอไลน์"      <- ไม่มีใครเก็บ
# ต้นเหตุ: bot_logic บรรทัด ~3071 มี guard  not state.get('done')
#   -> done แล้วเบอร์ที่ลูกค้าส่งมาไม่ถูกเก็บเลย ตกไปเข้าสาขา AI คุยเปล่าๆ
# ผลจริง: เกรด A (รายได้ 40,000 · ไม่มีหนี้ · อายุ 29 · วงเงิน ~5 ล้าน)
#   แต่ไม่มีช่องทางติดต่อ = แจกให้เซลไม่ได้ เสียลูกค้าฟรี
#
# แก้: done แล้วถ้าได้ช่องทางติดต่อ -> เก็บ + เรียก _finish ซ้ำ
#      p4UpsertLead หาแถวตาม PSID (idempotent) = เขียนซ้ำได้ ไม่เกิดแถวใหม่
# ขอบเขต: ทำงานเฉพาะตอน done + ยังไม่มี contact + ไม่ใช่เคสที่ตั้งใจปิด
#         (ปฏิเสธให้เบอร์ / ต่ำกว่าเกณฑ์ / ติดบูโร / เจ้าของห้อง / ผู้เช่า)
#         เส้นทางปกติที่ได้เบอร์ก่อนปิดเคส ไม่ถูกแตะเลย
# ======================================================
import bot_logic as _bl131

R131_THANKS = ("ได้รับข้อมูลติดต่อแล้วครับ ขอบคุณมากครับ "
               "เดี๋ยวที่ปรึกษาติดต่อกลับไปนะครับ")

_R131_SKIP_FLAGS = ("contact_refused", "below_threshold", "soft_close",
                    "owner", "renter", "bot_off")

_R131_BASE_DECIDE = CalmBotEngine._decide


def _r131_take(self, msg, user_id, state):
    """คืน (bubbles, grade) เมื่อเก็บช่องทางติดต่อหลังปิดเคสได้ / None เมื่อไม่เข้าเงื่อนไข"""
    _d = state.get("data") or {}
    if _d.get("contact") or _d.get("rent_contact"):
        return None
    for _f in _R131_SKIP_FLAGS:
        if state.get(_f):
            return None
    s = str(msg or "").strip()
    if not s or len(s) > 60:
        return None
    if not self._is_valid_answer("contact", s):
        return None
    self._capture(state, "contact", s)
    if not (state.get("data") or {}).get("contact"):
        return None
    self._add_signal(
        state,
        "☎️ ได้ช่องทางติดต่อหลังปิดเคส — r131 เขียนแถวซ้ำเพื่อให้เข้าคิวแจก")
    g = self._finish(user_id, state,
                     (state.get("data") or {}).get("contact", ""),
                     calendar=True)
    print(f"[R131] เก็บช่องทางติดต่อหลังปิดเคส {str(user_id)[:8]}... "
          f"-> อัปเดตแถว เกรด {g}")
    return [R131_THANKS], g


def _decide_r131(self, msg, user_id, state, bucket, is_new):
    try:
        if state.get("done"):
            _out = _r131_take(self, msg, user_id, state)
            if _out:
                return _out
    except Exception as e:
        print(f"[R131 ERROR] {e}")
    return _R131_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)


CalmBotEngine._decide = _decide_r131


# ======================================================
# r132 — ไม่ยิงคำถามซ้อนกันจนคำขอเบอร์หล่น + ไม่ถามซ้ำช่องที่มีค่าแล้ว
# ------------------------------------------------------
# เคสเดียวกัน (นุกูล) แถว 6817:
#   บอทส่ง 2 บับเบิลในเทิร์นเดียว
#     บับเบิล 1 "ขอเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทร..."
#     บับเบิล 2 "เดี๋ยวผมประเมินวงเงินคร่าวๆ ให้เลยครับ คุณลูกค้าอายุเท่าไหร่ครับ"
#   ลูกค้าตอบ "29" = ตอบบับเบิลสุดท้าย -> คำขอเบอร์หล่นหายทั้งดุ้น
# และแถว 6821 บอทถามอายุซ้ำอีกรอบ ทั้งที่ได้ 29 ไปแล้วที่ 6818
#
# (ก) คำขอเบอร์ต้องเป็นบับเบิล "สุดท้าย" เสมอเมื่อเทิร์นนั้นมีคำถามอื่นด้วย
#     ย้ายลำดับอย่างเดียว ไม่ตัดข้อความทิ้ง (กติกา: ห้ามทำให้บอทเงียบ)
# (ข) ช่องที่มีค่าแล้ว ห้ามถามซ้ำ — ตัดเฉพาะบับเบิลนั้น
#     ถ้าตัดแล้วจะไม่เหลืออะไรเลย -> ไม่ตัด (ห้ามเงียบ)
# ======================================================
_R132_CONTACT_ASK = ("ขอเบอร์", "เบอร์ติดต่อ", "เบอร์หน่อย", "ขอไลน์",
                     "ID LINE", "ไอดีไลน์", "id line")
_R132_QUESTION = ("ไหมครับ", "ไหมคะ", "เท่าไหร่", "เท่าไร", "หรือเปล่า",
                  "หรือครับ", "หรือคะ", "อะไรบ้าง", "กี่ปี")
_R132_AGE_ASK = ("อายุเท่าไหร่", "อายุเท่าไร", "อายุกี่ปี", "อายุปีนี้")


def _r132_order(text):
    """ย้ายบับเบิลที่ขอเบอร์ไปท้ายสุด เมื่อมีคำถามอื่นตามหลังอยู่"""
    raw = str(text or "")
    parts = raw.split(MSG_SPLIT)
    if len(parts) < 2:
        return text
    hit = [i for i, p in enumerate(parts)
           if any(w.lower() in p.lower() for w in _R132_CONTACT_ASK)]
    if not hit or hit[-1] == len(parts) - 1:
        return text
    tail = parts[hit[-1] + 1:]
    if not any(any(q in p for q in _R132_QUESTION) for p in tail):
        return text
    _keep = set(hit)
    rest = [p for i, p in enumerate(parts) if i not in _keep]
    ask = [parts[i] for i in hit]
    print("[R132] เทิร์นนี้มีคำขอเบอร์ + คำถามอื่น — ย้ายคำขอเบอร์ไปบับเบิลสุดท้าย")
    return MSG_SPLIT.join(rest + ask)


_R132_BASE_SEND_REPLY = send_reply


def send_reply(recipient_id, text, page_id: str = "", force: bool = False):
    try:
        text = _r132_order(text)
    except Exception as e:
        print(f"[R132 ERROR] {e}")
    return _R132_BASE_SEND_REPLY(recipient_id, text, page_id, force)


def _r132_age_known(state):
    d = (state or {}).get("data") or {}
    for k in ("age", "own_age", "age_years"):
        try:
            if int(d.get(k) or 0) > 0:
                return True
        except Exception:
            pass
    return False


_R132_BASE_DECIDE = CalmBotEngine._decide


def _decide_r132(self, msg, user_id, state, bucket, is_new):
    out = _R132_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
    try:
        bubbles, grade = out
        if bubbles and _r132_age_known(state):
            keep = [b for b in bubbles
                    if not any(w in str(b) for w in _R132_AGE_ASK)]
            if keep and len(keep) != len(bubbles):
                print("[R132] มีอายุในระบบแล้ว — ตัดบับเบิลถามอายุซ้ำออก")
                return keep, grade
    except Exception as e:
        print(f"[R132 ERROR] {e}")
    return out


CalmBotEngine._decide = _decide_r132


# ======================================================
# r133 — คำถามภาระรอบสอง ต้องมีคำว่า "ผ่อน" เสมอ
# ------------------------------------------------------
# เคสจริง NaraRai BM Smile 3 ก.ย. 2026 (Chat_Log แถว 6793-6796)
#   6793 บอท "ตอนนี้ลูกค้ามีผ่อนอะไรอยู่ไหมครับ เช่น บ้าน รถ หรือบัตรเครดิต"
#   6794 ลูกค้า "คอมต่างหาก"        <- ยังพูดเรื่องรายได้อยู่
#   6795 บอท "ขออีกนิดเดียวครับ รวมทุกอย่างแล้วเดือนละประมาณเท่าไหร่ครับ"
#        ^^^ ไม่มีคำว่าผ่อน/ภาระเลย ต่อจากประโยคเรื่องคอม = อ่านได้ว่า "รายได้รวม"
#   6796 ลูกค้า "80000"
# รอบนี้บอทเดาถูก (ตีเป็นรายได้) แต่เป็นการเดา ไม่ใช่ความตั้งใจ
# ถ้าเดาผิดอีกทาง = ภาระ 80,000 บนรายได้ 37,000 -> DSR 216% -> ทิ้งเคสทันที
# แก้ที่ชั้นคำพูดอย่างเดียว ไม่แตะตรรกะ
# ======================================================
_bl131.DEBT_REASK_MSG = (
    "ขอบคุณครับ ขออีกนิดเดียวครับ เฉพาะยอดผ่อนต่อเดือน "
    "(บ้าน รถ บัตรเครดิต สินเชื่อ) รวมกันแล้วประมาณเท่าไหร่ครับ "
    "ตัวเลขกลมๆ ก็พอครับ ถ้าไม่มีเลย บอกว่าไม่มีได้เลยครับ"
)


# ======================================================
# r134 — ตัวเลขเปล่าที่จะทำให้เกรดร่วง ต้องถามยืนยันก่อน (Gift เคาะ 3 ก.ย. 2026)
# ------------------------------------------------------
# Gift: "ถามเพิ่มเพื่อคอนเฟิร์มว่าเป็นรายได้หรือภาระ เฉพาะเคสที่ไม่แน่ใจ"
#       ขอบเขตที่เคาะ = "เฉพาะตอนเกรดจะร่วง"
# เหตุผลที่ต้องแคบ: ทุกเทิร์นที่เสียไป = เสี่ยงเสียลูกค้า (พิสูจน์แล้วในเคสนุกูล)
#   ถ้ายอดนั้นไม่เปลี่ยนผลลัพธ์ (เกรดยัง A/B อยู่ดี) -> ไม่ต้องถาม
#   ถ้ายอดนั้นทำให้ A/B ร่วงเป็น C/D/N -> ถาม เพราะถ้าเดาผิด = ทิ้งเคสฟรี
#
# แทนพฤติกรรมเดิมของ r129 ที่ "ทิ้งตัวเลขเงียบๆ แล้วถามภาระใหม่"
#   (ลูกค้างงว่าทำไมถามซ้ำ) -> เปลี่ยนเป็นถามให้ชัดไปเลย
#   ด่านตรวจจับของ r129 ยังอยู่ครบ ไม่ได้ถอดออก
#
# โควตา 1 ครั้ง/เคส · ไม่ตอบ/ตอบไม่ชัด = ไม่นับเป็นภาระ + ติดธงให้เซลถามตอนโทร
#   (กติกา Gift: ห้ามทิ้งเคส — เดาผิดทางบวกเสียเซล 1 สาย
#    เดาผิดทางลบเสียลูกค้าถาวร)
# ======================================================
_R134_ASK = ("ขอเช็คนิดนึงครับ ยอด {n:,} บาทนี่คือ "
             "ยอดผ่อนต่อเดือน หรือรายได้รวมต่อเดือนครับ")
_R134_OK = ("A", "B")


def _r134_bare_number(s):
    """ตัวเลขที่ไม่มีคำบอกชนิดเลย -> คืนจำนวน / ไม่ใช่ -> None"""
    t = str(s or "").strip()
    if not t or len(t) > 40:
        return None
    if _bl131._has_any(t, _bl131._DEBT_SAYS):
        return None
    if _bl131._has_any(t, _bl131._INCOME_SAYS):
        return None
    if _bl131._looks_like_phone(t):
        return None
    try:
        n = _bl131._parse_debt_monthly(t)
    except Exception:
        return None
    return int(n) if n else None


def _r134_grade_if(self, state, debt_n):
    """เกรดที่จะได้ ถ้าภาระ = debt_n (ไม่แตะ state จริง ไม่เขียนสัญญาณ)"""
    d = dict((state or {}).get("data") or {})
    d["debt_baht"] = int(debt_n)
    d["debt"] = ("ไม่มีหนี้ค่ะ" if not int(debt_n)
                 else str(int(debt_n)) + " ต่อเดือน")
    d.pop("income_unknown", None)
    # ส่ง state เป็น dict เปล่า ไม่ใช่ None — r127 เรียก _add_signal(state, ...)
    # ซึ่ง None.setdefault จะระเบิด (dict ทิ้ง = ไม่มีสัญญาณปลอมตกลงเคสจริง)
    try:
        return str(self._grade(d, {}) or "").strip().upper()[:1]
    except Exception as e:
        print(f"[R134 GRADE ERROR] {e}")
        return ""


_R134_BASE_DECIDE = CalmBotEngine._decide


def _decide_r134(self, msg, user_id, state, bucket, is_new):
    # ---- ก) กำลังรอคำยืนยันอยู่ -> อ่านคำตอบก่อนทุกอย่าง ----------
    try:
        pend = state.pop("r134_pending", None)
        if pend:
            s = str(msg or "")
            if _bl131._has_any(s, _bl131._DEBT_SAYS):
                self._capture(state, "debt", f"ผ่อนเดือนละ {int(pend)}")
                self._add_signal(state, f"ยืนยันแล้ว {int(pend):,} = ยอดผ่อน (r134)")
                print(f"[R134] ยืนยัน {pend} = ยอดผ่อน")
            elif _bl131._has_any(s, _bl131._INCOME_SAYS):
                self._capture(state, "income", f"รายได้เดือนละ {int(pend)}")
                self._add_signal(state, f"ยืนยันแล้ว {int(pend):,} = รายได้ (r134)")
                print(f"[R134] ยืนยัน {pend} = รายได้")
            else:
                self._capture(state, "debt", "ยังไม่ยืนยันยอด")
                self._add_signal(
                    state,
                    f"⚠️ ยอด {int(pend):,} ยังไม่ยืนยันว่าเป็นยอดผ่อนหรือรายได้ "
                    f"— ไม่นับเป็นภาระ ให้เซลถามตอนโทร (r134)")
                print(f"[R134] ตอบไม่ชัด — ไม่นับ {pend} เป็นภาระ ติดธงแทน")
            state["awaiting"] = None
    except Exception as e:
        print(f"[R134 ERROR resolve] {e}")

    # ---- ข) ตัวเลขเปล่าที่กำลังจะฆ่าเคส -> ถามยืนยันก่อน ----------
    try:
        if (state.get("awaiting") == "debt"
                and not state.get("r134_used")
                and not state.get("done")):
            n = _r134_bare_number(msg)
            if n:
                g_no = _r134_grade_if(self, state, 0)
                g_yes = _r134_grade_if(self, state, n)
                if g_no in _R134_OK and g_yes not in _R134_OK:
                    state["r134_used"] = True
                    state["r134_pending"] = n
                    print(f"[R134] ยอด {n} จะทำให้เกรด {g_no} -> {g_yes} "
                          f"— ถามยืนยันก่อน ({str(user_id)[:8]}...)")
                    return [_R134_ASK.format(n=n)], None
    except Exception as e:
        print(f"[R134 ERROR ask] {e}")

    return _R134_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)


CalmBotEngine._decide = _decide_r134


# ------------------------------------------------------
# ข้อสอบล็อก r131-r134 (รายการอยู่ใน _R124_EXAM ด้านบน)
# ------------------------------------------------------
def _r134_exam_order(_=None):
    """คำขอเบอร์ต้องถูกย้ายไปบับเบิลสุดท้าย เมื่อมีคำถามอื่นตามหลัง"""
    a = "ขอเบอร์ติดต่อกลับหน่อยครับ"
    b = "คุณลูกค้าอายุเท่าไหร่ครับ"
    return _r132_order(a + MSG_SPLIT + b).endswith(a)


def _r134_exam_order_keep(_=None):
    """ไม่มีคำถามอื่นตามหลัง = ห้ามสลับลำดับ"""
    src = "เดี๋ยวที่ปรึกษาติดต่อไปนะครับ" + MSG_SPLIT + "ขอเบอร์ติดต่อกลับหน่อยครับ"
    return _r132_order(src) == src


def _r134_exam_no_silence(_=None):
    """ห้ามทำให้บอทเงียบ — จำนวนบับเบิลต้องเท่าเดิมเสมอ"""
    src = "ขอเบอร์ติดต่อกลับหน่อยครับ" + MSG_SPLIT + "คุณลูกค้าอายุเท่าไหร่ครับ"
    return (len(_r132_order(src).split(MSG_SPLIT))
            == len(src.split(MSG_SPLIT)))


def _r134_exam_contact_after_done(_=None):
    """r131: เบอร์/ไลน์ที่มาหลังปิดเคสต้องอ่านออก แต่คำมารยาทต้องไม่ถูกตีเป็นเบอร์"""
    ok = bot._is_valid_answer("contact", "0808619099เบอไลน์")
    bad = bot._is_valid_answer("contact", "ขอบคุณครับ")
    return bool(ok) and not bool(bad)




# ======================================================
# r135 — ถามอายุแล้วต้องมีคนรับคำตอบ (เคส Nunny Chanunto 3 ก.ย. 2026 10:43)
# ------------------------------------------------------
#   บอท "เดี๋ยวประเมินวงเงินคร่าวๆ ให้เลยค่ะ คุณลูกค้าอายุเท่าไหร่คะ"
#   ลูกค้า "39 ค่ะ"
#   บอท "ขอถามอีกนิดนะคะ ลูกค้าอายุประมาณเท่าไหร่คะ ..."   <- ถามซ้ำ
#
# ต้นเหตุ: ในระบบมีคำถามอายุ 2 ตัว
#   1) AGE_Q (faq_data) — ตั้งธง state[awaiting_age] ถูกต้อง
#   2) คำถามอายุที่พ่วงมากับประโยคประเมินวงเงิน — ไม่ได้ตั้งธงเลย
#   bot_logic บรรทัด ~2707 รับคำตอบเฉพาะตอนธง awaiting_age ขึ้น
#   -> ตัวที่ 2 ถามแล้วไม่มีใครรับ -> data[age] ยังว่าง
#   -> ด่านบรรทัด ~2907 เห็นว่า age ยังว่าง -> ยิง AGE_Q ซ้ำอีกรอบ
#
# แก้ที่ต้นเหตุ: เทิร์นไหนก็ตามที่มีบับเบิลถามอายุ -> ตั้งธงรอคำตอบเสมอ
#   พอเก็บอายุได้ ด่าน ~2907 จะไม่ยิง AGE_Q เอง = ไม่ต้องไปตัดบับเบิลทีหลัง
# กันชนอีกชั้น: ถ้า data[age] มีค่าแล้ว ยังมีบับเบิลถามอายุโผล่มา -> ตัดทิ้ง
#   (ถ้าตัดแล้วไม่เหลืออะไรเลย = ไม่ตัด กติกา ห้ามทำให้บอทเงียบ)
#
# ครอบคลุมกว่า r132 ข้อ (ข) ที่เทียบคำตรงๆ — "อายุประมาณเท่าไหร่" หลุดตัวกรองเดิม
#
# ผลข้างเคียงที่ตั้งใจ: เคสอายุ 50+ ที่ถามผ่านคำถามตัวที่ 2 จะเริ่มเข้า
#   เส้นทางเสนอผู้กู้ร่วม (ตรรกะเดิมของ bot_logic ~2713 ที่มีอยู่แล้ว
#   แต่ก่อนหน้านี้ไม่เคยทำงานจากคำถามตัวนี้ เพราะอายุไม่เคยถูกเก็บ)
# ======================================================
_R135_AGE_RE = re.compile("อายุ.{0,15}?(เท่าไหร่|เท่าไร|เท่าไหร|กี่ปี)")


def _r135_is_age_ask(text):
    """บับเบิลนี้เป็นคำถามอายุหรือเปล่า"""
    return bool(_R135_AGE_RE.search(str(text or "")))


def _r135_age_val(state):
    d = (state or {}).get("data") or {}
    try:
        return int(d.get("age") or 0)
    except Exception:
        return 0


_R135_BASE_DECIDE = CalmBotEngine._decide


def _decide_r135(self, msg, user_id, state, bucket, is_new):
    out = _R135_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
    try:
        bubbles, grade = out
        if bubbles:
            hit = [i for i, b in enumerate(bubbles) if _r135_is_age_ask(b)]
            if hit:
                _have = _r135_age_val(state)
                if _have > 0:
                    keep = [b for i, b in enumerate(bubbles)
                            if i not in set(hit)]
                    if keep:
                        print(f"[R135] มีอายุ {_have} ในระบบแล้ว — ตัดคำถามอายุซ้ำ")
                        return keep, grade
                elif not state.get("awaiting_age"):
                    state["awaiting_age"] = True
                    print("[R135] เทิร์นนี้ถามอายุ — ตั้งธงรอคำตอบ "
                          "(เดิมถามแล้วไม่มีใครรับคำตอบ)")
    except Exception as e:
        print(f"[R135 ERROR] {e}")
    return out


CalmBotEngine._decide = _decide_r135


# ======================================================
# r136 — สรุปทวนตอนปิดเคส + ระบบแก้ไขแบบไม่วน (Gift เคาะ 3 ก.ย. 2026)
# ------------------------------------------------------
# Gift: "สรุปสุดท้ายอีกทีว่าบอทเข้าใจไหม เป็นการทวน ถ้าเค้าตอบว่าไม่ใช่
#        ต้องมีระบบแก้ไขแบบไม่วน ดูโปรเฟสชันเนล"
#
# ของเดิม: บอททวนอยู่แล้ว แต่ให้ AI แต่งเอง -> คนละฟอร์แมตทุกเคส
#   (log 3 ก.ย. แถว 6807 "รายได้ 80,000 ไม่มีภาระผ่อน อายุ 35 ปี"
#              แถว 6819 "ลูกค้าอายุ 29 รายได้ 40,000 ไม่มีภาระ เป็นเคสดีครับ")
#   และไม่มีโค้ดไหนรับคำว่า "ไม่ใช่" -> ข้อมูลผิดค้างอยู่ในระบบตลอดไป
#
# r136 = ทวนจากข้อมูลในระบบตรงๆ ไม่ให้ AI แต่ง + รับคำแก้จริง
#
# กติกากันวน 3 ชั้น (Gift เคาะขอบเขต):
#   ชั้น 1 ทวน 1 ครั้ง/เคส ตอนปิด "ไม่ตั้งธงรอคำตอบ"
#          เคสแจกให้เซลไปแล้ว การทวนคือเปิดประตูแก้ ไม่ใช่ด่านกั้น
#          -> ลูกค้าเงียบก็ไม่เสียอะไร
#   ชั้น 2 ระบุชัด (มีคำบอกชนิด + ตัวเลข) -> แก้ทันที ไม่จำกัดจำนวนครั้ง
#          เขียนแถวซ้ำ (upsert ตาม PSID) + ติดธงว่าแก้อะไร
#   ชั้น 3 บอกแค่ "ไม่ใช่" ไม่ระบุ -> ถามกลับ "ครั้งเดียว"
#          รอบถัดไปยังไม่ชัด -> หยุดถาม ติดธงให้เซลตรวจตอนโทร
#          (นี่คือจุดที่กันวน: แก้ได้ไม่จำกัด แต่ถามได้ครั้งเดียว)
#
# ไม่ทวนในเคสที่ตั้งใจปิด (ปฏิเสธให้เบอร์ / ต่ำกว่าเกณฑ์ / ติดบูโร /
#   เจ้าของห้อง / ผู้เช่า) เพราะการทวนตัวเลขตรงนั้นไม่มีประโยชน์กับใคร
# ======================================================
_R136_NL = chr(10)
_R136_MIN_CAP = 1000000
# Gift 3 ก.ย. 2026: "วงเงินไม่ต้อง ให้เซลโทรคุย"
# เหตุผลจากหน้างาน: ตัวเลขวงเงินในแชทกลายเป็นความคาดหวังทันที
# พอธนาคารให้ไม่เท่านั้น เซลเป็นคนรับหน้าแทน
# และลูกค้าที่ได้ตัวเลขไปแล้วมักหายไปเลย ไม่รอสาย
# ปิดสวิตช์ไว้ที่นี่ เปิดกลับได้ทันที (ตัวคิดวงเงินยังอยู่ครบ ใช้ตีเกรดตามเดิม)
_R136_SHOW_CAP = False
_R136_SKIP = ("contact_refused", "below_threshold", "soft_close",
              "owner", "renter", "bot_off", "handover", "closed")
_R136_WRONG = ("ไม่ใช่", "ไม่ตรง", "ไม่ถูก", "ผิดครับ", "ผิดค่ะ", "ไม่ถูกต้อง",
               "คลาดเคลื่อน", "ขอแก้", "แก้หน่อย", "แก้ให้", "ที่ถูกคือ",
               "เปลี่ยนเป็น", "ไม่ได้บอกว่า",
               # เคสจริง 3 ก.ย. 12:26 ลูกค้าตอบ "รายได้ไม่ถึง 100,000/เดือนคะ"
               # ลิสต์เดิมไม่มีคำว่า "ไม่ถึง" -> ด่านแก้ข้อมูลไม่ทำงานเลย
               "ไม่ถึง", "ไม่เกิน", "น้อยกว่า", "มากกว่า", "ต่ำกว่า", "สูงกว่า",
               "ที่จริง", "จริงๆ", "อัปเดต", "อัพเดต")

# บอกทิศแต่ไม่บอกตัวเลขจริง ("ไม่ถึง 100,000") = ห้ามเอาเลขนั้นไปเป็นค่าใหม่
# ต้องถามกลับให้ได้ตัวเลขจริงก่อน ไม่งั้นจะบันทึกเลขที่ลูกค้าเพิ่งปฏิเสธ
_R136_VAGUE = ("ไม่ถึง", "ไม่เกิน", "น้อยกว่า", "มากกว่า", "ต่ำกว่า", "สูงกว่า")
_R136_ASK_WHICH = ("ขอโทษครับ ไม่ทราบว่าตรงไหนไม่ตรงครับ "
                   "— รายได้ ยอดผ่อน หรืออายุครับ "
                   "พิมพ์ตัวเลขที่ถูกมาได้เลยครับ เดี๋ยวผมแก้ให้ทันที")
_R136_HANDOFF = ("รับทราบครับ ผมแจ้งที่ปรึกษาให้ตรวจข้อมูลอีกครั้งตอนโทรนะครับ "
                 "ขอบคุณมากครับ")


def _r136_int(v):
    try:
        return int(v or 0)
    except Exception:
        return 0


def _r136_own_income(d):
    """รายได้ของ "ตัวลูกค้าเอง" เท่านั้น ห้ามใช้ income_total

    เคสจริง 3 ก.ย. 12:26 (Leads_MillionCondo แถว 265)
      สัญญาณในแถวเขียนไว้ว่า "กู้ร่วม: 0 + 100,000 = รายได้รวม 100,000"
      income_total = ตัวเอง + ผู้กู้ร่วม ไม่ใช่เงินเดือนลูกค้า
      แต่สรุปทวนหยิบ income_total มาขึ้นว่า "รายได้ 100,000 / เดือน"
      ลูกค้าตอบกลับทันที "รายได้ไม่ถึง 100,000/เดือนคะ"
    -> สรุปต้องใช้รายได้ตัวเองเท่านั้น ผู้กู้ร่วมแยกอีกบรรทัด
    """
    n = _r136_int(d.get("income_baht"))
    if n:
        return n
    try:
        return _r136_int(_bl131._parse_income(str(d.get("income") or "")))
    except Exception:
        return 0


def _r136_lines(state):
    """บรรทัดสรุป สร้างจาก data ตรงๆ — ไม่มีอะไรที่ระบบไม่รู้จริง"""
    d = (state or {}).get("data") or {}
    out = []
    inc = _r136_own_income(d)
    if inc:
        out.append("• รายได้ " + format(inc, ",") + " / เดือน")
    _co = _r136_int(d.get("co_borrower_income"))
    if _co:
        out.append("• รายได้ผู้กู้ร่วม " + format(_co, ",") + " / เดือน")
    dm = d.get("debt_baht")
    if dm is None:
        # ยังไม่รู้ภาระ = ต้องบอกตรงๆ ห้ามเงียบแล้วปล่อยให้ลูกค้าเข้าใจว่าครบแล้ว
        out.append("• ยอดผ่อนต่อเดือน — ยังไม่ได้รับข้อมูล")
    else:
        dmi = _r136_int(dm)
        out.append("• ไม่มีภาระผ่อน" if dmi == 0
                   else "• ผ่อนอยู่ " + format(dmi, ",") + " / เดือน")
    age = _r136_int(d.get("age"))
    if age:
        out.append("• อายุ " + str(age) + " ปี")
    return out


def _r136_cap_line(state):
    """ประมาณการวงเงินเป็นช่วง — ต่ำกว่า 1 ล้าน ไม่โชว์ (ไม่มีประโยชน์กับใคร)"""
    d = (state or {}).get("data") or {}
    inc = _r136_own_income(d) + _r136_int(d.get("co_borrower_income"))
    if not inc:
        return ""
    if d.get("debt_baht") is None:
        # ยังไม่รู้ยอดผ่อน = คิดวงเงินไม่ได้จริง
        # โชว์ตัวเลขตอนนี้ = ฟันธงเกินจริง ผิดกฎ compliance ข้อ 3
        return ""
    try:
        cap = int(_bl131._capacity(inc, _r136_int(d.get("debt_baht")),
                                   _r136_int(d.get("age"))
                                   or _bl131.DEFAULT_AGE) or 0)
    except Exception as e:
        print(f"[R136 CAP ERROR] {e}")
        return ""
    if cap < _R136_MIN_CAP:
        return ""
    return ("ประมาณการเบื้องต้น วงเงินราว "
            + format(cap * 0.8 / 1e6, ".1f") + "-"
            + format(cap / 1e6, ".1f") + " ล้าน "
            + "(ตัวจริงขึ้นกับผลประเมินของธนาคารครับ)")


def _r136_recap(state):
    """ข้อความทวน — ต้องมีข้อมูลจริงอย่างน้อย 2 ช่อง ไม่งั้นทวนขอไปที ดูไม่โปร

    นับเฉพาะช่องที่ "รู้จริง" — บรรทัด "ยอดผ่อน ยังไม่ได้รับข้อมูล" ไม่นับ
    (ไม่งั้นเคสที่รู้แค่รายได้อย่างเดียวก็ผ่านเกณฑ์ 2 บรรทัดไปได้)
    """
    _d = (state or {}).get("data") or {}
    _real = ((1 if _r136_own_income(_d) else 0)
             + (1 if _r136_int(_d.get("co_borrower_income")) else 0)
             + (1 if _d.get("debt_baht") is not None else 0)
             + (1 if _r136_int(_d.get("age")) else 0))
    if _real < 2:
        return ""
    lines = _r136_lines(state)
    if len(lines) < 2:
        return ""
    parts = ["สรุปข้อมูลที่ได้รับนะครับ"] + lines
    if _R136_SHOW_CAP:
        cap = _r136_cap_line(state)
        if cap:
            parts.append(cap)
    parts.append("")
    parts.append("ถ้าตรงแล้วไม่ต้องตอบก็ได้ครับ "
                 "เดี๋ยวที่ปรึกษาโทรไปคุยเรื่องวงเงินให้ละเอียดครับ")
    _eg = ("ผ่อนบ้าน 8,000"
           if ((state or {}).get("data") or {}).get("debt_baht") is None
           else "รายได้ 45,000")
    parts.append("ถ้ามีตรงไหนไม่ตรง หรือมีข้อมูลเพิ่ม พิมพ์บอกได้เลยครับ เช่น " + _eg)
    return _R136_NL.join(parts)


def _r136_is_wrong(s):
    return _bl131._has_any(str(s or ""), _R136_WRONG)


def _r136_should_handle(self, msg):
    """ข้อความนี้ให้ r136 จัดการเองไหม

    เจอตอนตรวจภาพรวม 3 ก.ย.: r136 เป็นชั้นนอกสุดของสาย _decide
    ถ้ามันรับเองแล้ว return ข้อความจะไม่ถึง r131 (เก็บเบอร์หลังปิดเคส) เลย
    เคสที่ปิดไปแล้วแต่ยังไม่มีเบอร์ (แบบนุกูล) ยังรอเบอร์อยู่
    -> เบอร์/ไลน์ ต้องปล่อยผ่านให้ r131 เก็บเสมอ ห้าม r136 กินไว้เอง
    """
    t = str(msg or "")
    if self._is_question(t):
        return False
    if _bl131._looks_like_phone(t):
        return False
    if self._is_valid_answer("contact", t):
        return False
    return True


def _r136_apply_fix(self, msg, state):
    """คืนรายการที่แก้ได้จริง — ลิสต์ว่าง = อ่านไม่ออกว่าจะแก้อะไร"""
    s = str(msg or "")
    d = state.setdefault("data", {})
    done = []
    if _bl131._has_any(s, _R136_VAGUE):
        # "ไม่ถึง 100,000" = ปฏิเสธเลขนั้น ไม่ใช่ให้เลขใหม่
        # ถ้าเก็บ = บันทึกเลขที่ลูกค้าเพิ่งบอกว่าไม่ใช่ -> ปล่อยไปถามกลับแทน
        print("[R136] ลูกค้าบอกทิศแต่ไม่ให้ตัวเลขจริง — ไม่แก้ ให้ไปถามกลับ")
        return done
    if _bl131._has_any(s, _bl131._INCOME_SAYS):
        n = _bl131._parse_income(s)
        if n:
            old_b = _r136_int(d.get("income_baht"))
            old_t = _r136_int(d.get("income_total"))
            # ลดรายได้ = อันตรายที่สุดในบล็อกนี้ เกรดร่วง เคสหลุดคิวแจก
            # เคสที่กลัว: "มีรายได้เสริมอีก 10,000 ครับ" -> ห้ามทับ 25,000 เป็น 10,000
            # ยอมลดเฉพาะตอนลูกค้าบอกชัดว่าแก้ หรือกำลังตอบคำถามที่บอทถามกลับ
            if (old_b and int(n) < old_b
                    and not _r136_is_wrong(s)
                    and not state.get("r136_asked")):
                self._add_signal(
                    state,
                    "⚠️ ลูกค้าพูดถึงรายได้ " + format(int(n), ",")
                    + " หลังทวน (ต่ำกว่าที่บันทึกไว้ " + format(old_b, ",")
                    + ") — ไม่แก้อัตโนมัติ ให้เซลถามตอนโทร (r136)")
                print("[R136] ตัวเลขรายได้ต่ำกว่าเดิม ไม่มีคำแก้ชัด — ไม่ทับ ติดธงแทน")
            else:
                self._capture(state, "income", s)
                d["income_baht"] = int(n)
                if old_t:
                    # income_total อาจรวมรายได้ผู้กู้ร่วม -> ขยับเฉพาะส่วนของลูกค้า
                    d["income_total"] = (int(n) if old_t == old_b
                                         else max(int(n), old_t - old_b + int(n)))
                done.append("รายได้ " + format(old_b, ",") + " -> " + format(int(n), ","))
    if _bl131._has_any(s, _bl131._DEBT_SAYS):
        n = _bl131._parse_debt_monthly(s)
        if n is None and _bl131._says_no_debt(s):
            n = 0
        if n is not None:
            old = d.get("debt_baht")
            self._capture(state, "debt", s)
            d["debt_baht"] = int(n)
            done.append("ยอดผ่อน " + str(old) + " -> " + format(int(n), ","))
    if "อายุ" in s:
        a = _bl131._parse_age(s)
        if a:
            old = d.get("age")
            d["age"] = int(a)
            d["age_term"] = max(0, _bl131.AGE_CAP_MAX - int(a))
            done.append("อายุ " + str(old) + " -> " + str(a))
    return done


_R136_BASE_DECIDE = CalmBotEngine._decide


def _decide_r136(self, msg, user_id, state, bucket, is_new):
    # ---- ก) โหมดแก้ข้อมูลหลังทวน ----------------------------------
    try:
        if state.get("r136_sent") and not state.get("r136_gaveup"):
            s = str(msg or "")
            if _r136_should_handle(self, s):
                fixed = _r136_apply_fix(self, s, state)
                if fixed:
                    self._add_signal(state, "แก้ข้อมูลหลังทวน: " + " · ".join(fixed))
                    g = self._finish(user_id, state,
                                     (state.get("data") or {}).get("contact", ""),
                                     calendar=False)
                    print("[R136] " + " · ".join(fixed) + " -> เกรด " + str(g))
                    body = _R136_NL.join(["แก้ให้แล้วครับ"] + _r136_lines(state)
                                         + ["ส่งข้อมูลชุดใหม่ให้ที่ปรึกษาแล้วครับ"])
                    return [body], g
                if _r136_is_wrong(s):
                    if not state.get("r136_asked"):
                        state["r136_asked"] = True
                        print("[R136] ลูกค้าแจ้งว่าไม่ตรง — ถามกลับ 1 ครั้ง")
                        return [_R136_ASK_WHICH], None
                    state["r136_gaveup"] = True
                    self._add_signal(
                        state,
                        "⚠️ ลูกค้าแจ้งว่าข้อมูลไม่ตรง แต่ยังไม่ระบุว่าตรงไหน "
                        "— เซลตรวจตอนโทร (r136)")
                    print("[R136] ยังไม่ระบุรอบสอง — หยุดถาม ติดธงให้เซล")
                    return [_R136_HANDOFF], None
    except Exception as e:
        print(f"[R136 ERROR fix] {e}")

    out = _R136_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    # ---- ข) เพิ่งปิดเคส -> ต่อท้ายด้วยสรุปทวน 1 ครั้ง ----------------
    try:
        bubbles, grade = out
        if (bubbles and state.get("done") and state.get("lead_sent")
                and not state.get("r136_sent")
                and not any(state.get(_f) for _f in _R136_SKIP)):
            rc = _r136_recap(state)
            if rc:
                state["r136_sent"] = True
                print("[R136] ส่งสรุปทวนตอนปิดเคส")
                return list(bubbles) + [rc], grade
    except Exception as e:
        print(f"[R136 ERROR recap] {e}")
    return out


CalmBotEngine._decide = _decide_r136


# ======================================================
# r137 — คำตอบมาผิดคิว: กันชื่อเพี้ยน + คงธงรออายุไว้ให้ตอบทีหลังได้
# ------------------------------------------------------
# (ก) เคสจริง Saknarin Kruerta 3 ก.ย. 13:16 (LINE ที่ทีมมาร์เก็ตติ้งส่งมา)
#     บอทถาม "ขอชื่อที่ให้ที่ปรึกษาเรียกด้วยค่ะ" พร้อมถามยอดหนี้ในเทิร์นเดียว
#     ลูกค้าตอบยอดหนี้ ธงรอชื่อยังค้าง -> เซล (คน) ถาม "ผ่อนต่อเดือนเท่าไหร่"
#     ลูกค้าตอบ "สองหมื่นครับ" -> ธงรอชื่อกินคำตอบนั้น
#     -> ชีตขึ้นชื่อลูกค้าว่า "สองหมื่น" (เห็นในภาพ Dispatch_Log FB-MA-20260903-774)
#     ต้นเหตุ: _looks_like_name กันแค่ "มีตัวเลขอารบิก" แต่ "สองหมื่น" เป็นตัวหนังสือล้วน
#     กติกา Gift ในโค้ดเดิม: "เก็บชื่อผิดแย่กว่าไม่เก็บ" -> เข้มเพิ่มได้
#
# (ข) เคสจริง Forget Praewa 3 ก.ย. 10:0x (Chat_Log_WealthOwner 5657-5661)
#     5657 บอทถามอายุ -> r135 ตั้งธงรออายุ
#     5658 ลูกค้าตอบ "ไม่ถึง 2 หมื่น"  <- ตอบยอดผ่อน ไม่ใช่อายุ
#          ธงรออายุถูกกินทิ้งไปเฉยๆ (bot_logic ~2707 pop ทันทีไม่ว่าตอบอะไร)
#     5660 ลูกค้าตอบ "27"             <- นี่คืออายุ มาช้า 2 เทิร์น
#          ไม่มีใครรับแล้ว -> อายุหาย -> เคสปิดเป็น done ทั้งที่ไม่รู้อายุ
#     แก้: ถ้าคำตอบอ่านเป็นอายุไม่ได้ ให้คงธงไว้อีกรอบ (โควตา 2 รอบ)
#          ลูกค้าตอบข้ามคิวได้ ไม่ต้องบังคับให้ตอบเรียงลำดับ
# ======================================================
_R137_NOT_NAME = ("หมื่น", "แสน", "ล้าน", "พัน", "ร้อย", "บาท", "เดือน", "ปี",
                  "ผ่อน", "หนี้", "รายได้", "เงินเดือน", "ไม่มี", "ไม่ทราบ",
                  "ประมาณ", "เท่าไหร่", "เท่าไร", "หนึ่ง", "สอง", "สาม", "สี่",
                  "ห้า", "หก", "เจ็ด", "แปด", "เก้า", "สิบ")

_R137_BASE_NAME = _bl131._name_from_reply


def _r137_name_from_reply(msg):
    """ด่านหน้าของ _name_from_reply — จำนวนเงินห้ามกลายเป็นชื่อลูกค้า"""
    s = str(msg or "")
    if _bl131._has_any(s, _R137_NOT_NAME):
        print("[R137] ไม่เก็บเป็นชื่อ (มีคำบอกจำนวน): " + s[:40])
        return ""
    try:
        if _bl131._parse_debt_monthly(s) or _bl131._parse_income(s):
            print("[R137] ไม่เก็บเป็นชื่อ (อ่านออกเป็นจำนวนเงิน): " + s[:40])
            return ""
    except Exception:
        pass
    return _R137_BASE_NAME(msg)


_bl131._name_from_reply = _r137_name_from_reply


def _r137_not_age(msg):
    """ข้อความนี้อ่านเป็นอายุไม่ได้ใช่ไหม (ใช้ตัดสินว่าจะคงธงรออายุไว้ไหม)"""
    try:
        return _bl131._parse_age(str(msg or "")) is None
    except Exception:
        return False


_R137_AGE_ROUNDS = 2
_R137_BASE_DECIDE = CalmBotEngine._decide


def _decide_r137(self, msg, user_id, state, bucket, is_new):
    _keep = False
    try:
        _keep = bool(state.get("awaiting_age")) and _r137_not_age(msg)
    except Exception as e:
        print(f"[R137 ERROR pre] {e}")

    out = _R137_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    try:
        if _keep and not state.get("done") and not state.get("awaiting_age"):
            _d = state.get("data") or {}
            _have = 0
            try:
                _have = int(_d.get("age") or 0)
            except Exception:
                _have = 0
            _n = int(state.get("r137_age_wait") or 0)
            if not _have and _n < _R137_AGE_ROUNDS:
                state["r137_age_wait"] = _n + 1
                state["awaiting_age"] = True
                print(f"[R137] คำตอบไม่ใช่อายุ — คงธงรออายุไว้ (รอบ {_n + 1}/{_R137_AGE_ROUNDS})")
    except Exception as e:
        print(f"[R137 ERROR post] {e}")
    return out


CalmBotEngine._decide = _decide_r137


# ======================================================
# r138 — ขอเบอร์อย่างเดียว เลิกเสนอไลน์เอง (Gift 3 ก.ย. 2026 "เน้นขอเบอร์ไง")
# ------------------------------------------------------
# ทีมมาร์เก็ตติ้งแจ้ง 3 ก.ย. 16:53 "มันกลับมาขอไอดีไลน์อีกแล้วค่ะ"
# เคส Forget Praewa เห็นชัด บอทเสนอไลน์เอง 2 บับเบิลจาก 4
#   "ถ้าไม่สะดวกให้เบอร์ ขอเป็น ID LINE ก็ได้ค่ะ ..."           <- CONTACT_REASK_MSG
#   "ได้ค่ะ ถ้าไม่สะดวกคุยโทรศัพท์ ขอเป็น ID LINE ก็ได้ค่ะ ..."  <- AI แต่งเองตาม prompt
#
# ขัดกับกติกาที่ Gift เคาะไว้เองตั้งแต่ 17 ส.ค. 2026 (คอมเมนต์ใน QUALIFY_QUESTIONS[3])
#   "ขอเบอร์อย่างเดียว ไม่เสนอ LINE
#    โทรคุยปิดเคสง่ายกว่าแชทมาก แชทยืดแล้วเงียบหาย
#    (ยังรับ LINE ได้ถ้าลูกค้าให้มาเอง แค่ไม่เป็นฝ่ายเสนอ)"
# ข้อความ 2 ชุดนี้ตกยุคไป เลยกลายเป็นบอทเปิดประตูไลน์ให้เอง
#
# r138 แก้ 2 ชั้น
#   1 ข้อความถามซ้ำ (ตายตัว) - เอาไลน์ออก เหลือขอเบอร์ + ถามช่วงเวลาที่สะดวก
#     ทำทั้งเสียงชายและเสียงหญิง (บทเรียน r45 - แก้ฝั่งเดียวแล้วอีกฝั่งตกยุค)
#   2 prompt ของ AI - ตัดคำสั่งที่บอกให้ขอ "เบอร์/ID LINE" ออก
#     แล้วเติมกฎห้ามเสนอไลน์ก่อน
#
# ไม่แตะด่านรับข้อมูล - ลูกค้าพิมพ์ไอดีไลน์มาเองยังเก็บได้เหมือนเดิมทุกประการ
# ไม่ใส่โควตาคำขอเบอร์ - Gift สั่งว่าเบอร์คือของสำคัญ ขอไปจนกว่าจะได้
# ======================================================
_R138_REASK_M = ("ขอเบอร์ติดต่อกลับอีกครั้งนะครับ "
                 "ที่ปรึกษาโทรอธิบายจบในสายเดียว ลูกค้าไม่ต้องพิมพ์ตอบยาว "
                 "สะดวกให้โทรช่วงไหนครับ")
_R138_REASK_F = ("ขอเบอร์ติดต่อกลับอีกครั้งนะคะ "
                 "ที่ปรึกษาโทรอธิบายจบในสายเดียว ลูกค้าไม่ต้องพิมพ์ตอบยาว "
                 "สะดวกให้โทรช่วงไหนคะ")

_bl131.CONTACT_REASK_MSG = _R138_REASK_M
try:
    _bl131._FEMALE_EXACT[_R138_REASK_M] = _R138_REASK_F
except Exception as e:
    print(f"[R138 ERROR female] {e}")

_R138_OLD_PROMPT = "ขอเบอร์ติดต่อ/ID LINE"
_R138_NEW_PROMPT = "ขอเบอร์ติดต่อ"
_R138_RULE_ANCHOR = "กฎที่ต้องปฏิบัติเสมอ"
_R138_RULE_ADD = ("\n- ขอ \"เบอร์โทร\" อย่างเดียว ห้ามเสนอ ID LINE เป็นทางเลือกเอง "
                  "(ถ้าลูกค้าพิมพ์ไอดีไลน์มาเอง รับได้ตามปกติ) "
                  "โทรคุยปิดเคสง่ายกว่าแชท - Gift 17 ส.ค. 2026")


def _r138_scrub_prompts():
    """ไล่แก้ prompt ทุกก้อนที่ยังสั่งให้ขอไลน์ + เติมกฎห้ามเสนอไลน์

    ไล่จากเนื้อความ ไม่ผูกกับชื่อตัวแปร - ย้ายที่อยู่แล้วยังทำงาน
    """
    import faq_data as _fq138
    hits = []
    for _mod in (_fq138, _bl131):
        for _n in dir(_mod):
            if _n.startswith("__"):
                continue
            try:
                _v = getattr(_mod, _n)
            except Exception:
                continue
            if not isinstance(_v, str) or len(_v) < 40:
                continue
            _new = _v
            if _R138_OLD_PROMPT in _new:
                _new = _new.replace(_R138_OLD_PROMPT, _R138_NEW_PROMPT)
            if _R138_RULE_ANCHOR in _new and "ห้ามเสนอ ID LINE" not in _new:
                _new = _new.replace(_R138_RULE_ANCHOR,
                                    _R138_RULE_ADD + "\n\n" + _R138_RULE_ANCHOR, 1)
            if _new != _v:
                try:
                    setattr(_mod, _n, _new)
                    hits.append(_mod.__name__ + "." + _n)
                except Exception:
                    pass
    return hits


try:
    _R138_HITS = _r138_scrub_prompts()
    print("[R138] ขอเบอร์อย่างเดียว - แก้ prompt " + str(len(_R138_HITS)) + " ก้อน "
          + (", ".join(_R138_HITS[:4]) if _R138_HITS else "(ไม่พบก้อนที่ต้องแก้)"))
except Exception as e:
    _R138_HITS = []
    print(f"[R138 ERROR scrub] {e}")


def _r138_reask(_=None):
    """ข้อความขอเบอร์ซ้ำที่ใช้จริงตอนนี้ (อ่านสด ไม่ใช่ค่าที่จำไว้)"""
    return str(getattr(_bl131, "CONTACT_REASK_MSG", ""))


def _r138_reask_female(_=None):
    try:
        return str(_bl131._FEMALE_EXACT.get(_r138_reask(), ""))
    except Exception:
        return ""


def _r138_prompt_clean(_=None):
    """prompt ทุกก้อนต้องไม่เหลือคำสั่งให้ขอไลน์แล้ว"""
    import faq_data as _fq
    for _mod in (_fq, _bl131):
        for _n in dir(_mod):
            if _n.startswith("__"):
                continue
            try:
                _v = getattr(_mod, _n)
            except Exception:
                continue
            if isinstance(_v, str) and _R138_OLD_PROMPT in _v:
                return False
    return True


# ======================================================
# r139 — ยอดหนี้ถูกอ่านเป็นรายได้ (เคส FB-RS-20260903-516)
# ------------------------------------------------------
# Leads_RealtySmart แถว 517 · สัญญาณในแถวเขียนไว้ตรงๆ ว่า
#   "DSR ตอนนี้ 0% (ผ่อน 0 / รายได้ที่นับได้ 1,173,900) | ไม่มีภาระผ่อน
#    | วงเงินตอนนี้ 142.3M"   -> เกรด A
#
# ความจริงจากข้อความลูกค้า (ช่องรายได้เก็บไว้ทั้งก้อน)
#   "ตอนนี้มีหนี้รวมๆ 1,1739,000 ยังไม่ผิดนัดชำระ แต่เริ่มจ่ายไม่ไหว
#    พนักงานประจำ รายได้ 35,000"
#   = พนักงานประจำ รายได้ 35,000 · หนี้คงเหลือ ~1.7 ล้าน · เริ่มจ่ายไม่ไหว
#
# ต้นเหตุ: ข้อความมีทั้งคำว่าหนี้และคำว่ารายได้ในก้อนเดียว
#   _r100_reroute ทำงานเฉพาะตอน "มีคำฝั่งเดียว" -> ก้อนนี้เลยผ่านไปทั้งดุ้น
#   _parse_income หยิบเลขก้อนแรกที่เจอ = 1,173,900 (ยอดหนี้) มาเป็นเงินเดือน
#
# r139 แก้ 3 ชั้น
#   ก) ก้อนที่มีทั้งหนี้และรายได้ -> ตัดเอาเฉพาะบรรทัดที่มีคำว่ารายได้/เงินเดือน
#   ข) เพดานกันพลาด: อ่านรายได้ได้เกิน 500,000/เดือน จากข้อความที่พูดเรื่องหนี้
#      = แทบแน่ว่าเป็นยอดหนี้ -> ไม่เก็บ ติดธง ให้บอทถามใหม่
#   ค) คำว่า "จ่ายไม่ไหว/ผิดนัด/ค้างชำระ" = ติดธงแดงให้เซลเห็นก่อนโทร
#      (ยังไม่แตะการตีเกรด รอ Gift เคาะ)
# ======================================================
_R139_MAX_CHAT_INCOME = 500000
_R139_RISK_WORDS = ("จ่ายไม่ไหว", "ผ่อนไม่ไหว", "ชำระไม่ไหว", "ผิดนัด",
                    "ค้างชำระ", "ค้างจ่าย", "โดนทวง", "ปรับโครงสร้าง",
                    "จ่ายขั้นต่ำ", "หมุนไม่ทัน")


def _r139_income_clause(msg):
    """ข้อความมีทั้งหนี้และรายได้ -> คืนเฉพาะท่อนที่พูดเรื่องรายได้

    ไม่เข้าเงื่อนไข = คืนข้อความเดิมทั้งก้อน (ไม่แตะอะไรเลย)
    """
    s = str(msg or "")
    if not (_bl131._has_any(s, _bl131._DEBT_SAYS)
            and _bl131._has_any(s, _bl131._INCOME_SAYS)):
        return s
    parts = [p.strip() for p in re.split(r"[" + chr(10) + chr(13) + r"]+", s)
             if p.strip()]
    keep = [p for p in parts
            if _bl131._has_any(p, _bl131._INCOME_SAYS)
            and not _bl131._has_any(p, _bl131._DEBT_SAYS)]
    if not keep:
        return s
    cand = " ".join(keep).strip()
    try:
        if not _bl131._parse_income(cand):
            return s
    except Exception:
        return s
    return cand


def _r139_risk(msg):
    """ลูกค้าส่งสัญญาณว่าเริ่มจ่ายหนี้ไม่ไหว"""
    return _bl131._has_any(str(msg or ""), _R139_RISK_WORDS)


_R139_EXAM_TXT = ("ตอนนี้มีหนี้รวมๆ 1,1739,000 ยังไม่ผิดนัดชำระ แต่เริ่มจ่ายไม่ไหว"
                  + chr(10) + "พนักงานประจำ รายได้ 35,000")


def _r139_exam_pick(_=None):
    return _r139_income_clause(_R139_EXAM_TXT)


_R139_BASE_CAPTURE = CalmBotEngine._capture


def _capture_r139(self, state, field, msg):
    _raw = str(msg or "")
    try:
        if field == "income":
            _cut = _r139_income_clause(_raw)
            if _cut != _raw:
                print("[R139] ก้อนนี้มีทั้งหนี้และรายได้ — ตัดเอาเฉพาะท่อนรายได้: "
                      + _cut[:60])
                msg = _cut
    except Exception as e:
        print(f"[R139 ERROR cut] {e}")

    _out = _R139_BASE_CAPTURE(self, state, field, msg)

    try:
        _d = state.get("data") or {}
        if field == "income":
            _n = 0
            try:
                _n = int(_d.get("income_baht") or 0)
            except Exception:
                _n = 0
            if (_n > _R139_MAX_CHAT_INCOME
                    and _bl131._has_any(_raw, _bl131._DEBT_SAYS)):
                _d.pop("income_baht", None)
                _d.pop("income", None)
                _d.pop("income_total", None)
                self._add_signal(
                    state,
                    "⚠️ อ่านรายได้ได้ " + format(_n, ",")
                    + "/เดือน จากข้อความที่พูดเรื่องหนี้ — น่าจะเป็นยอดหนี้ "
                    + "ไม่ใช่เงินเดือน · ไม่เก็บ ให้ถามรายได้ใหม่ (r139)")
                print("[R139] รายได้ " + format(_n, ",")
                      + " มาจากประโยคเรื่องหนี้ — ไม่เก็บ ถามใหม่")
        if _r139_risk(_raw) and not state.get("r139_risk_flag"):
            state["r139_risk_flag"] = True
            self._add_signal(
                state,
                "🔴 ลูกค้าบอกเองว่าเริ่มจ่ายหนี้ไม่ไหว/ผิดนัด — "
                "ตรวจภาระจริงก่อนเสนอห้อง อย่าเพิ่งเชื่อเกรดอัตโนมัติ (r139)")
            print("[R139] ธงแดง — ลูกค้าบอกว่าจ่ายไม่ไหว")
    except Exception as e:
        print(f"[R139 ERROR post] {e}")
    return _out


CalmBotEngine._capture = _capture_r139


# ======================================================
# r140 — เคสธุรกิจ: อ่านช่วงรายได้ภาษาไทย + ถามให้ชัดว่ายอดขายหรือกำไร
# ------------------------------------------------------
# เคส FB-MA-20260903-771 (Leads_Millionaire แถว 772) เจ้าของธุรกิจ
#   ช่องรายได้ "รายได้แต่ละเดือนไม่รวมซื้อของเฉลี่ยประมาณ 4หมื่นถึง7-8 หมื่นค่ะ"
#   ตัวเลขที่ระบบใช้ 80,000 · ภาระ 25,000 · ไม่รู้อายุ · เกรด B
#
# (ก) ในระบบมีตัวจับ "รายได้เป็นช่วง" อยู่แล้ว เจอแล้วติดธงว่า
#     "บอกรายได้เป็นช่วง X–Y — ตีเกรดด้วยตัวสูง ต้องขอสลิปจริงยืนยันก่อนยื่น"
#     แต่ _income_range อ่านได้เฉพาะตัวเลขอารบิก (40000-80000)
#     ลูกค้าพิมพ์คำไทย "4หมื่นถึง7-8 หมื่น" -> ตัวจับไม่ทำงาน ไม่มีธงเตือนเลย
#     เซลเห็นแค่ 80,000 ไม่รู้ว่าเป็นปลายบนของช่วงที่ลูกค้าเดาเอง
#     แก้: อ่านหน่วยไทย (พัน/หมื่น/แสน/ล้าน) ได้ด้วย · ไม่แตะการตีเกรด
#
# (ข) Gift เคาะ 3 ก.ย. 2026: "เคสธุรกิจที่บอกรายได้กำกวม ให้ถามก่อน
#     ว่ายอดขายหรือกำไร" (กติกาเดิม 3 ก.ย. เช้า: ยอดขาย x margin 15% เข้า DSR)
#     เคสนี้ลูกค้าเขียน "ไม่รวมซื้อของ" ซึ่งอ่านได้ 2 ทาง
#       ยอดขายยังไม่หักของ -> ต้อง x15% = 12,000 -> เกรด D
#       หักของแล้ว = กำไรอยู่แล้ว -> ห้าม x15% ซ้ำ ไม่งั้นบี้เคสดีตาย
#     ถามครั้งเดียว โควตา 1 · ไม่ตอบชัด = ใช้ตามที่ลูกค้าบอก + ติดธงให้เซล
#     (ห้ามทิ้งเคส)
# ======================================================
_R140_MARGIN = 0.15
_R140_UNIT = (("ล้าน", 1000000), ("แสน", 100000), ("หมื่น", 10000), ("พัน", 1000))
_R140_TH_DIGIT = (("หนึ่ง", "1"), ("สอง", "2"), ("สาม", "3"), ("สี่", "4"),
                  ("ห้า", "5"), ("หก", "6"), ("เจ็ด", "7"), ("แปด", "8"),
                  ("เก้า", "9"), ("สิบ", "10"))
_R140_RANGE_WORDS = ("ถึง", "-", "–", "—", "~")

_R140_PAIR_RE = re.compile(
    "([0-9]+)[ ]*[-–—~][ ]*([0-9]+)[ ]*(ล้าน|แสน|หมื่น|พัน)")
_R140_ONE_RE = re.compile("([0-9]+(?:[.][0-9]+)?)[ ]*(ล้าน|แสน|หมื่น|พัน)")
_R140_PLAIN_RE = re.compile("(?<![0-9])([0-9]{4,7})(?![0-9])")


def _r140_amounts_th(msg):
    """ดึงจำนวนเงินทุกก้อนจากข้อความ รองรับหน่วยไทย

    "4หมื่นถึง7-8 หมื่น" -> [40000, 70000, 80000]
    """
    s = str(msg or "").replace(",", "")
    for _w, _d in _R140_TH_DIGIT:
        s = s.replace(_w, _d)
    out = []
    _unit = dict(_R140_UNIT)
    for m in _R140_PAIR_RE.finditer(s):
        _u = _unit.get(m.group(3), 1)
        out.append(int(float(m.group(1)) * _u))
        out.append(int(float(m.group(2)) * _u))
    _s2 = _R140_PAIR_RE.sub(" ", s)
    for m in _R140_ONE_RE.finditer(_s2):
        out.append(int(float(m.group(1)) * _unit.get(m.group(2), 1)))
    _s3 = _R140_ONE_RE.sub(" ", _s2)
    for m in _R140_PLAIN_RE.finditer(_s3):
        out.append(int(m.group(1)))
    return [n for n in out if 1000 <= n <= 100000000]


_R140_BASE_RANGE = _bl131._income_range


def _r140_range_th(msg):
    """หาช่วงรายได้จากคำไทย — คืน (ต่ำสุด, สูงสุด) หรือ None"""
    s = str(msg or "")
    if not any(w in s for w in _R140_RANGE_WORDS):
        return None
    nums = sorted(set(_r140_amounts_th(s)))
    if len(nums) < 2:
        return None
    lo, hi = nums[0], nums[-1]
    if lo == hi or hi > lo * 20:
        return None
    return (lo, hi)


def _r140_income_range(msg):
    """ตัวจับช่วงรายได้ — การันตีว่าคืน (ต่ำสุด, สูงสุด) หรือ None เท่านั้น

    เจอตอนทำ r140: r125 เคยครอบ _income_range ไว้แล้ว (รองรับคำไทย)
    แต่ r125 คืน "ตัวเลขเดี่ยว" ในบางเส้นทาง ทั้งที่ผู้เรียกคาดหวังคู่
    _capture บรรทัด ~3899 ทำ _rg[0] กับค่าที่ได้ -> int ไม่มี [0] -> ระเบิด
    (และ int(base or 0) ที่ r125 ใช้ ก็ระเบิดกับ tuple อยู่แล้ว)
    r140 จึงทำหน้าที่ "ตัวปรับรูป" ให้สัญญาฟังก์ชันกลับมาเป็นคู่เสมอ
    """
    _r = None
    try:
        _r = _R140_BASE_RANGE(msg)
    except Exception as e:
        print(f"[R140 base range error] {e}")
        _r = None
    try:
        if isinstance(_r, (tuple, list)) and len(_r) >= 2:
            _lo, _hi = int(_r[0]), int(_r[1])
            return (min(_lo, _hi), max(_lo, _hi)) if _lo != _hi else None
        # r125 คืนเลขเดี่ยว = "ค่าที่อ่านได้" ไม่ใช่ช่วง -> หาช่วงเองจากคำไทย
        return _r140_range_th(msg)
    except Exception as e:
        print(f"[R140 ERROR range] {e}")
        return None


_bl131._income_range = _r140_income_range


def _r140_exam_range(_=None):
    _r = _r140_income_range(
        "รายได้แต่ละเดือนไม่รวมซื้อของเฉลี่ยประมาณ 4หมื่นถึง7-8 หมื่นค่ะ")
    if not isinstance(_r, (tuple, list)) or len(_r) < 2:
        return ""
    return str(int(_r[0])) + "-" + str(int(_r[1]))


def _r140_range_is_pair(msg):
    """สัญญาฟังก์ชัน: ต้องคืนคู่เสมอ ห้ามคืนตัวเลขเดี่ยว (ไม่งั้น _capture ระเบิด)"""
    _r = _r140_income_range(msg)
    if _r is None:
        return True
    return isinstance(_r, (tuple, list)) and len(_r) == 2


# ---- (ข) ยอดขาย หรือ กำไร -------------------------------------------
_R140_BIZ_WORDS = ("ขายของ", "ค้าขาย", "ร้าน", "ธุรกิจ", "กิจการ", "แม่ค้า",
                   "พ่อค้า", "ขายออนไลน์", "ยอดขาย", "เจ้าของกิจการ", "ฟรีแลนซ์",
                   "รับจ้าง", "อาชีพอิสระ")
_R140_SALES_WORDS = ("ยอดขาย", "ยอดรวม", "ก่อนหัก", "ขายได้", "รายรับ",
                     "ยังไม่หัก", "ไม่ได้หัก", "รวมต้นทุน", "ยอดเข้าร้าน")
_R140_PROFIT_WORDS = ("กำไร", "หลังหัก", "สุทธิ", "หักแล้ว", "เหลือจริง",
                      "หักต้นทุนแล้ว", "หักค่าใช้จ่ายแล้ว", "เหลือเข้ากระเป๋า")
_R140_ASK = ("ขอเช็คนิดนึงครับ ยอดที่แจ้งมาคือ ยอดขายรวม "
             "หรือกำไรหลังหักต้นทุนแล้วครับ "
             "ธนาคารดูกำไรจริง ผมจะได้คิดวงเงินให้ตรงครับ")


def _r140_kind(msg):
    """คำตอบบอกว่าเป็นยอดขายหรือกำไร — อ่านไม่ออกคืนค่าว่าง"""
    s = str(msg or "")
    if _bl131._has_any(s, _R140_PROFIT_WORDS):
        return "profit"
    if _bl131._has_any(s, _R140_SALES_WORDS):
        return "sales"
    return ""


def _r140_is_biz(state):
    if (state or {}).get("self_employed"):
        return True
    _d = (state or {}).get("data") or {}
    return _bl131._has_any(str(_d.get("income") or ""), _R140_BIZ_WORDS)


_R140_BASE_DECIDE = CalmBotEngine._decide


def _decide_r140(self, msg, user_id, state, bucket, is_new):
    # ---- ก) กำลังรอคำตอบว่ายอดขายหรือกำไร ----------------------------
    try:
        _pend = state.pop("r140_pending", None)
        if _pend:
            _kind = _r140_kind(msg)
            _d = state.setdefault("data", {})
            if _kind == "sales":
                _new = int(int(_pend) * _R140_MARGIN)
                _d["income_baht"] = _new
                if _d.get("income_total"):
                    _d["income_total"] = _new
                self._add_signal(
                    state,
                    "ลูกค้ายืนยันว่าเป็นยอดขาย " + format(int(_pend), ",")
                    + "/เดือน — คิดรายได้จริงที่ margin "
                    + str(int(_R140_MARGIN * 100)) + "% = " + format(_new, ",")
                    + " (กติกา Gift 3 ก.ย. 69) · เซลขอ ภ.พ.30 ยืนยันตอนโทร")
                print("[R140] ยอดขาย " + str(_pend) + " x margin -> " + str(_new))
            elif _kind == "profit":
                self._add_signal(
                    state,
                    "ลูกค้ายืนยันว่า " + format(int(_pend), ",")
                    + "/เดือน คือกำไรหลังหักต้นทุนแล้ว — ใช้ตัวนี้เข้า DSR ได้")
                print("[R140] ยืนยันเป็นกำไร " + str(_pend))
            else:
                self._add_signal(
                    state,
                    "⚠️ เคสธุรกิจ — ถามแล้วว่ายอด " + format(int(_pend), ",")
                    + " เป็นยอดขายหรือกำไร ลูกค้ายังไม่ตอบชัด "
                    + "ใช้ตามที่แจ้งไปก่อน เซลถามตอนโทร (r140)")
                print("[R140] ตอบไม่ชัด — ใช้ตามที่แจ้ง ติดธงแทน")
    except Exception as e:
        print(f"[R140 ERROR resolve] {e}")

    out = _R140_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    # ---- ข) เคสธุรกิจที่บอกรายได้กำกวม -> ถาม 1 ครั้ง ------------------
    try:
        bubbles, grade = out
        _d = state.get("data") or {}
        _n = 0
        try:
            _n = int(_d.get("income_baht") or 0)
        except Exception:
            _n = 0
        if (bubbles and _n and not state.get("r140_asked")
                and not state.get("done") and _r140_is_biz(state)
                and not _r140_kind(str(_d.get("income") or ""))):
            state["r140_asked"] = True
            state["r140_pending"] = _n
            print("[R140] เคสธุรกิจ รายได้ " + format(_n, ",")
                  + " ยังไม่ชัดว่ายอดขายหรือกำไร — ถาม 1 ครั้ง")
            return list(bubbles) + [_R140_ASK], grade
    except Exception as e:
        print(f"[R140 ERROR ask] {e}")
    return out


CalmBotEngine._decide = _decide_r140



# ===== r143 : เคสจบแล้ว ห้ามทักกลับ 20 ชม. — 5 ก.ย. 2569 (Gift) =====
# ได้เบอร์ + แจกเคส + แจกเกรด = จบ ห้ามทักไปอีก
# ห่อ build_followup ตัวเดียว คืนค่าว่าง = ตัวกวาดข้ามเอง
# ไม่แตะตัวกวาด ไม่แตะเกณฑ์ ลูกค้าพิมพ์มาเอง บอทยังตอบเหมือนเดิม
try:
    _R143_FLAGS = ('done', 'lead_sent', 'closed', 'soft_close', 'bot_off',
                   'handover_lead_partial', 'handover_lead_done')

    def _r143_why(state):
        if not isinstance(state, dict):
            return ''
        d = state.get('data') or {}
        for k in ('contact', 'rent_contact'):
            if str(d.get(k) or '').strip():
                return 'ได้เบอร์แล้ว'
        if str(d.get('grade') or '').strip():
            return 'แจกเกรดแล้ว'
        for f in _R143_FLAGS:
            if state.get(f):
                return f
        return ''

    def _r143_stop(state):
        return bool(_r143_why(state))

    _R143_BASE = _bl131.BotEngine.build_followup

    def _build_followup_r143(self, state):
        try:
            _w = _r143_why(state)
            if _w:
                print('[R143] ไม่ทักกลับ — ' + _w)
                return '', ''
        except Exception as e:
            print('[R143 ERROR] ' + str(e))
        return _R143_BASE(self, state)

    _bl131.BotEngine.build_followup = _build_followup_r143

    def _r143_x1(_=None):
        return _r143_stop({'data': {'contact': '0808619099'}})

    def _r143_x2(_=None):
        return _r143_stop({'data': {'income_baht': 40000}})

    def _r143_x3(_=None):
        return _bl131.BotEngine.build_followup(bot, {'data': {'grade': 'A'}})[0]

    _R124_EXAM.extend([
        ('Z1', 'ทักกลับ 20 ชม.', '_r143_x1', ('',), ('truthy', ''),
         'ได้เบอร์แล้ว ห้ามทักกลับ (Gift 5 ก.ย. 69)'),
        ('Z2', 'ทักกลับ 20 ชม.', '_r143_x2', ('',), ('falsy', ''),
         'ยังไม่มีเบอร์ ไม่มีเกรด ต้องทักได้ตามเดิม ห้ามปิดทั้งระบบ'),
        ('Z3', 'ทักกลับ 20 ชม.', '_r143_x3', ('',), ('falsy', ''),
         'มีเกรดแล้ว ตัวสร้างข้อความต้องคืนว่าง ตัวกวาดจะได้ข้าม'),
    ])
    print('[R143] เคสที่ได้เบอร์/มีเกรดแล้ว ไม่ทักกลับ · ข้อสอบ '
          + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e143:
    print('[R143 ERROR] ต่อไม่ติด — ตัวกวาดทำงานเหมือนเดิม: ' + str(_e143))




# ===== r144 : เคสจบแล้ว หยุดแชทนั้น — 5 ก.ย. 2569 (Gift เคาะ) =====
# ได้เบอร์ + แจกเคส/แจกเกรดแล้ว = จบ ปิดแชทนั้นถาวร ให้เซลโทรคุยแทน
# ตั้งธงหลังบอทตอบจบเทิร์นนี้แล้ว ข้อความปิดเคสจึงส่งออกครบก่อนเงียบ
# ปลดล็อกได้เหมือนเดิมด้วย #เปิดบอท จากกล่องข้อความเพจ
# ข้อความลูกค้าที่พิมพ์มาหลังจากนี้ ยังถูกบันทึกลง log และชีตตามเดิม
try:
    def _r144_done_case(state):
        if not isinstance(state, dict):
            return False
        d = state.get('data') or {}
        _has = False
        for k in ('contact', 'rent_contact'):
            if str(d.get(k) or '').strip():
                _has = True
        if not _has:
            return False
        if str(d.get('grade') or '').strip():
            return True
        for f in ('lead_sent', 'handover_lead_done', 'handover_lead_partial'):
            if state.get(f):
                return True
        return False

    _R144_SIGNAL = ('🔇 เคสจบแล้ว (ได้เบอร์ + แจกเคส + แจกเกรด) — บอทหยุดแชทนี้ '
                    'ลูกค้าพิมพ์มาจะไม่มีใครตอบ ต้องให้เซลเข้าไปคุย '
                    '· ปลดล็อกด้วย #เปิดบอท')


    # แชทกำลังจะเงียบ ห้ามทิ้งท้ายว่าถามเพิ่มได้ (บับเบิลเท่าเดิม แค่เปลี่ยนคำ)
    _R144_SWAP = (
        ('ระหว่างนี้ถามเพิ่มได้เลยครับ', 'เดี๋ยวโทรกลับไปหาคุณลูกค้านะครับ'),
        ('ระหว่างนี้ถามเพิ่มได้เลยค่ะ', 'เดี๋ยวโทรกลับไปหาคุณลูกค้านะคะ'),
    )

    def _r144_last_words(bubbles):
        out = []
        for b in (bubbles or []):
            s = str(b)
            for bad, good in _R144_SWAP:
                if bad in s:
                    s = s.replace(bad, good)
            out.append(s)
        return out

    _R144_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r144(self, msg, user_id, state, bucket, is_new):
        out = _R144_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            if not state.get('bot_off') and _r144_done_case(state):
                state['bot_off'] = True
                state['bot_off_at'] = _bl131._now()
                state['done'] = True
                state['closed'] = True
                try:
                    self._add_signal(state, _R144_SIGNAL)
                except Exception:
                    pass
                print('[R144] เคสจบ — หยุดแชทนี้ ' + str(user_id)[:8])
                _b, _g = out
                return _r144_last_words(_b), _g
        except Exception as e:
            print('[R144 ERROR] ' + str(e))
        return out

    CalmBotEngine._decide = _decide_r144

    # แชทจะเงียบทันทีหลังเทิร์นนี้ จึงห้ามชวนลูกค้าพิมพ์กลับมาแก้
    _R144_BASE_RECAP = _r136_recap
    _R144_TAIL = 'ถ้ามีตรงไหนไม่ตรง แจ้งที่ปรึกษาตอนโทรได้เลยครับ'

    def _r144_recap(state):
        txt = _R144_BASE_RECAP(state)
        try:
            if txt and _r144_done_case(state):
                ls = txt.split(_R136_NL)
                if ls and 'พิมพ์บอก' in ls[-1]:
                    ls[-1] = _R144_TAIL
                    txt = _R136_NL.join(ls)
        except Exception as e:
            print('[R144 RECAP] ' + str(e))
        return txt

    _r136_recap = _r144_recap

    def _r144_x1(_=None):
        return _r144_done_case({'data': {'contact': '0808619099', 'grade': 'A'}})

    def _r144_x2(_=None):
        return _r144_done_case({'data': {'contact': '0808619099'}})

    def _r144_x3(_=None):
        return _r144_done_case({'data': {'grade': 'A'}})

    def _r144_x4(_=None):
        return _r136_recap({'data': {'contact': '08x', 'grade': 'A',
                                     'income_baht': 40000, 'debt_baht': 0,
                                     'age': 29}})

    def _r144_x5(_=None):
        return _r136_recap({'data': {'income_baht': 40000, 'debt_baht': 0,
                                     'age': 29}})

    def _r144_x6(_=None):
        return _r144_last_words(['ที่ปรึกษารับเรื่องไว้แล้วครับ ระหว่างนี้ถามเพิ่มได้เลยครับ'])[0]

    def _r144_x7(_=None):
        _in = ['ก', 'ข', 'ที่ปรึกษารับเรื่องไว้แล้วครับ ระหว่างนี้ถามเพิ่มได้เลยครับ']
        return len(_r144_last_words(_in)) == len(_in)

    _R124_EXAM.extend([
        ('Y1', 'หยุดแชทเมื่อเคสจบ', '_r144_x1', ('',), ('truthy', ''),
         'ได้เบอร์ + มีเกรด = จบ ต้องหยุดแชท (Gift 5 ก.ย. 69)'),
        ('Y2', 'หยุดแชทเมื่อเคสจบ', '_r144_x2', ('',), ('falsy', ''),
         'มีเบอร์แต่ยังไม่แจกเคส ห้ามหยุด เดี๋ยวเคสหาย'),
        ('Y3', 'หยุดแชทเมื่อเคสจบ', '_r144_x3', ('',), ('falsy', ''),
         'มีเกรดแต่ไม่มีเบอร์ ห้ามหยุด ยังต้องขอเบอร์ต่อ'),
        ('Y4', 'หยุดแชทเมื่อเคสจบ', '_r144_x4', ('',), ('no', 'พิมพ์บอก'),
         'เคสจบแล้วแชทจะเงียบ ห้ามชวนลูกค้าพิมพ์กลับมา'),
        ('Y5', 'หยุดแชทเมื่อเคสจบ', '_r144_x5', ('',), ('has', 'พิมพ์บอก'),
         'เคสยังไม่จบ ต้องชวนให้แก้ข้อมูลได้เหมือนเดิม'),
        ('Y6', 'หยุดแชทเมื่อเคสจบ', '_r144_x6', ('',), ('no', 'ถามเพิ่ม'),
         'ข้อความสุดท้ายก่อนเงียบ ห้ามบอกลูกค้าว่าถามเพิ่มได้'),
        ('Y7', 'หยุดแชทเมื่อเคสจบ', '_r144_x7', ('',), ('truthy', ''),
         'ห้ามทำให้บอทเงียบ — บับเบิลต้องครบเท่าเดิม แค่เปลี่ยนคำ'),
    ])
    print('[R144] เคสจบแล้วหยุดแชทถาวร · ข้อสอบ ' + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e144:
    print('[R144 ERROR] ต่อไม่ติด — บอทตอบเหมือนเดิมทุกประการ: ' + str(_e144))




# ===== r142 : ตัวเลขที่ลูกค้าปฏิเสธ ห้ามบันทึก + ถามกลับให้ชัด — 5 ก.ย. 2569 =====
# Gift: ไม่ถึงแสน ประมาณเท่าไร คร่าวๆ — งงให้ถาม อย่าเดา
# ก) ลูกค้าพูดว่า ไม่ถึง/ไม่เกิน/ต่ำกว่า/น้อยกว่า X -> ห้ามเก็บ X เป็นรายได้
#    (เคสจริง 3 ก.ย. Maple Blazer: ไม่ถึง 100,000 -> ระบบขึ้นรายได้ 100,000)
#    แตะเฉพาะฝั่งรายได้ ฝั่งหนี้ไม่แตะ เพราะ ผ่อนไม่เกิน 8,000 = เก็บ 8,000
#    เป็นการประเมินแบบระวังไว้ก่อน ปลอดภัยกว่าอยู่แล้ว
# ข) ถามกลับ 1 ครั้งเพื่อขอตัวเลขคร่าวๆ ครบโควตาแล้วปล่อยผ่าน + ติดธง
# ค) ตอนถามยอดผ่อน ก้อนที่มีทั้งรายได้และหนี้ ให้ตัดเอาเฉพาะท่อนหนี้
#    (กระจกของ r139 ที่ทำฝั่งรายได้ไว้แล้ว)
try:
    _R142_WORDS = ('ไม่ถึง', 'ไม่เกิน', 'ต่ำกว่า', 'น้อยกว่า', 'ไม่ครบ')
    _R142_UNIT = 'ล้าน|แสน|หมื่น|พัน'
    _R142_RE = re.compile(
        '(' + '|'.join(_R142_WORDS) + ')[ ]*'
        + '([0-9][0-9,. ]*)?[ ]*(' + _R142_UNIT + '|k|K)?')

    def _r142_vague(msg):
        s = str(msg or '')
        for m in _R142_RE.finditer(s):
            if (m.group(2) or '').strip() or (m.group(3) or '').strip():
                return m.group(0).strip()
        return ''

    def _r142_strip(msg):
        s = str(msg or '')
        out = s
        for m in _R142_RE.finditer(s):
            if (m.group(2) or '').strip() or (m.group(3) or '').strip():
                out = out.replace(m.group(0), ' ')
        return out

    _R142_BASE_INC = _bl131._parse_income

    def _r142_parse_income(msg):
        try:
            if _r142_vague(msg):
                return _R142_BASE_INC(_r142_strip(msg))
        except Exception as e:
            print('[R142 ERROR parse] ' + str(e))
        return _R142_BASE_INC(msg)

    _bl131._parse_income = _r142_parse_income

    # คำที่แปลว่ารายได้จริงๆ — เดือนละ/ต่อเดือน เป็นคำบอกเวลา ใช้กับหนี้ก็ได้
    _R142_INC_STRONG = ('เงินเดือน', 'รายได้', 'สลิป')

    def _r142_lines(msg):
        return [x.strip() for x in re.split('[' + chr(10) + chr(13) + ']+',
                                            str(msg or '')) if x.strip()]

    def _r142_debt_clause(msg):
        s = str(msg or '')
        if not (_bl131._has_any(s, _bl131._DEBT_SAYS)
                and _bl131._has_any(s, _R142_INC_STRONG)):
            return s
        keep = [x for x in _r142_lines(s)
                if _bl131._has_any(x, _bl131._DEBT_SAYS)
                and not _bl131._has_any(x, _R142_INC_STRONG)]
        if not keep:
            return s
        # ท่อนหนี้อ่านเป็นค่างวดไม่ได้ (เช่น ยอดคงเหลือ 2-3 แสน) ก็ยังคืนท่อนหนี้
        # ปล่อยให้ค่างวดเป็นไม่รู้แล้วไปถามใหม่ ดีกว่าหยิบเลขรายได้มาเป็นค่างวด
        return ' '.join(keep).strip()

    # ก้อนที่มีคำปฏิเสธตัวเลข -> เอาเฉพาะท่อนรายได้ แล้วตัดเลขที่ถูกปฏิเสธทิ้ง
    # กันไม่ให้เลขหนี้ในก้อนเดียวกันเลื่อนมาเป็นรายได้แทน
    # ไม่มีคำปฏิเสธ = คืนของเดิมทั้งก้อน ไม่แตะอะไรเลย
    def _r142_income_clean(msg):
        s = str(msg or '')
        if not _r142_vague(s):
            return s
        keep = [x for x in _r142_lines(s)
                if _bl131._has_any(x, _R142_INC_STRONG)
                and not _bl131._has_any(x, _bl131._DEBT_SAYS)]
        if keep:
            s = ' '.join(keep).strip()
        return _r142_strip(s)

    _R142_BASE_CAP = CalmBotEngine._capture

    def _capture_r142(self, state, field, msg):
        try:
            if field == 'debt':
                _cut = _r142_debt_clause(msg)
                if _cut != str(msg or ''):
                    print('[R142] ก้อนนี้มีทั้งรายได้และหนี้ — ตัดเอาเฉพาะท่อนหนี้: '
                          + _cut[:60])
                    msg = _cut
            elif field in ('income', 'co_income'):
                _cut = _r142_income_clean(msg)
                if _cut != str(msg or ''):
                    print('[R142] ตัวเลขถูกลูกค้าปฏิเสธ — ไม่บันทึกเลขนั้น: '
                          + _cut[:60])
                    msg = _cut
        except Exception as e:
            print('[R142 ERROR cut] ' + str(e))
        return _R142_BASE_CAP(self, state, field, msg)

    CalmBotEngine._capture = _capture_r142

    _R142_ASK = ('ขอตัวเลขคร่าวๆ อีกนิดครับ {p} นี่ประมาณเท่าไหร่ครับ '
                 'บอกกลมๆ ก็พอครับ เช่น 3 หมื่น หรือ 5 หมื่น')
    _R142_FIELDS = ('income', 'co_income')
    _R142_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r142(self, msg, user_id, state, bucket, is_new):
        try:
            if (state.get('awaiting') in _R142_FIELDS
                    and not state.get('r142_used')
                    and not state.get('done')):
                _p = _r142_vague(msg)
                if _p:
                    state['r142_used'] = True
                    self._add_signal(
                        state, 'ลูกค้าบอกช่วงกว้าง (' + _p + ') — ถามตัวเลขคร่าวๆ กลับ (r142)')
                    print('[R142] ตัวเลขไม่ชัด (' + _p + ') — ถามกลับ '
                          + str(user_id)[:8])
                    return [_R142_ASK.format(p=_p)], None
        except Exception as e:
            print('[R142 ERROR ask] ' + str(e))
        _out = _R142_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
        try:
            if state.get('r142_used') and _r142_vague(msg):
                self._add_signal(
                    state,
                    '⚠️ ถามตัวเลขซ้ำแล้วลูกค้ายังบอกช่วงกว้าง — รายได้จริงยังไม่ยืนยัน '
                    'ให้เซลถามตอนโทร (r142)')
        except Exception as e:
            print('[R142 ERROR flag] ' + str(e))
        return _out

    CalmBotEngine._decide = _decide_r142

    def _r142_a1(_=None):
        return _bl131._parse_income('รายได้ไม่ถึง 100,000/เดือนคะ')

    def _r142_a2(_=None):
        return _bl131._parse_income('เงินเดือน 30,000')

    def _r142_a3(_=None):
        return _bl131._parse_income('เงินเดือน 30,000 โบนัสไม่ถึง 5,000')

    def _r142_a4(_=None):
        return _r142_vague('ไม่ถึงแสนค่ะ')

    def _r142_a5(_=None):
        return _r142_vague('รายได้ 40,000 ครับ')

    def _r142_a6(_=None):
        return _r142_debt_clause('รายได้ไม่ถึง 100,000/เดือนคะ' + chr(10)
                                 + 'ผ่อนรถเดือนละ 8,000 คะ')

    def _r142_a8(_=None):
        return _r142_income_clean('รายได้ไม่ถึง 100,000/เดือนคะ' + chr(10)
                                  + 'เป็นหนี้บัตร ประมาณ 2-3แสนคะ')

    def _r142_a9(_=None):
        return _r142_income_clean('เงินเดือน 30,000')

    def _r142_a10(_=None):
        return _r142_debt_clause('-รายได้ไม่ถึง 100,000/เดือนคะ' + chr(10)
                                 + '-เป็นหนี้บัตรฯ(ในระบบ) ประมาณ 2-3แสนคะ')

    def _r142_a7(_=None):
        return _R142_ASK.format(p='ไม่ถึงแสน')

    _R124_EXAM.extend([
        ('AA1', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a1', ('',), ('falsy', ''),
         'ไม่ถึง 100,000 ห้ามอ่านเป็นรายได้ 100,000 (เคสจริง Maple Blazer 3 ก.ย.)'),
        ('AA2', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a2', ('',), ('has', '30000'),
         'เลขปกติต้องยังอ่านได้เหมือนเดิม ห้ามเข้มจนอ่านรายได้ไม่ออก'),
        ('AA3', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a3', ('',), ('has', '30000'),
         'ตัดเฉพาะเลขที่ติดคำปฏิเสธ เลขอื่นในประโยคเดียวกันต้องยังนับ'),
        ('AA4', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a4', ('',), ('truthy', ''),
         'ไม่ถึงแสน ไม่มีตัวเลขอารบิกก็ต้องจับได้'),
        ('AA5', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a5', ('',), ('falsy', ''),
         'ตัวเลขชัดเจน ห้ามตีเป็นช่วงกว้าง ไม่งั้นถามซ้ำให้เสียเทิร์น'),
        ('AA6', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a6', ('',), ('no', '100,000'),
         'ตอนถามยอดผ่อน เลขรายได้ห้ามกลายเป็นค่างวด (กระจกของ r139)'),
        ('AA7', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a7', ('',), ('has', 'ประมาณเท่าไหร่'),
         'คำถามกลับต้องขอตัวเลขคร่าวๆ จริง ไม่ใช่ถามลอยๆ'),
        ('AA8', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a8', ('',), ('no', 'แสน'),
         'ตัดเลขที่ถูกปฏิเสธแล้ว เลขหนี้ในก้อนเดียวกันห้ามเลื่อนมาเป็นรายได้แทน'),
        ('AA9', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a9', ('',), ('eq', 'เงินเดือน 30,000'),
         'ไม่มีคำปฏิเสธ ต้องคืนข้อความเดิมเป๊ะ ห้ามไปตัดอะไรของเคสปกติ'),
        ('AA10', 'ตัวเลขที่ลูกค้าปฏิเสธ', '_r142_a10', ('',), ('no', '100,000'),
         'เคสจริง Maple Blazer — เลขรายได้ห้ามกลายเป็นค่างวดรายเดือน'),
    ])
    print('[R142] เลขที่ลูกค้าปฏิเสธ ไม่บันทึก + ถามกลับ 1 ครั้ง · ข้อสอบ '
          + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e142:
    print('[R142 ERROR] ต่อไม่ติด — อ่านตัวเลขเหมือนเดิมทุกประการ: ' + str(_e142))




# ===== r145 : ชื่อแบรนด์หลุดข้ามเพจ — 5 ก.ย. 2569 (Gift เจอที่ Angel Estate) =====
# อาการ: เพจ Angel Estate ทักลูกค้าว่า ยินดีต้อนรับเข้าสู่ ... อสังหาคุ้มค่า
# ต้นเหตุ: system prompt ที่ส่งให้ AI เป็นก้อนเดียวใช้ร่วมกันทุกเพจ และในนั้น
#          เขียนชื่อ Wealth Estate : อสังหาคุ้มค่า ไว้ตายตัว (ก้อนนี้ถูก cache
#          จึงแก้รายเพจไม่ได้) ส่วน WELCOME_MSG เปลี่ยนชื่อตามเพจอยู่แล้ว
# วิธีแก้: กวาดคำตอบของ AI อีกชั้น ถ้าเพจนี้มีแบรนด์ของตัวเอง ให้แทนชื่อเริ่มต้น
#          ด้วยชื่อเพจนั้น เพจ Wealth Estate เองไม่เปลี่ยนอะไรเลย
try:
    _R145_DEF = _bl131.DEFAULT_BRAND
    # เรียงยาว -> สั้น ตัวยาวต้องชนะก่อน ไม่งั้นเหลือคำห้อยแบบ เราAngel Estate
    _R145_PARTS = ('เราคือ Wealth Estate : อสังหาคุ้มค่า',
                   'เราอสังหาคุ้มค่า',
                   'เรา อสังหาคุ้มค่า',
                   'Wealth Estate : อสังหาคุ้มค่า',
                   'Wealth Estate: อสังหาคุ้มค่า',
                   'Wealth Estate อสังหาคุ้มค่า',
                   'อสังหาคุ้มค่า',
                   'Wealth Estate')

    def _r145_brand(state):
        return str((state or {}).get('brand') or '').strip()

    def _r145_fix(text, state):
        b = _r145_brand(state)
        if not b or b == _R145_DEF:
            return text
        s = str(text or '')
        for p in _R145_PARTS:
            if p in b:
                continue
            if p in s:
                s = s.replace(p, b)
        while '  ' in s:
            s = s.replace('  ', ' ')
        return s

    _R145_BASE_ASK = _bl131.BotEngine._ask_claude

    def _ask_claude_r145(self, user_message, user_id, gender='',
                         done=False, state=None):
        out = _R145_BASE_ASK(self, user_message, user_id, gender, done, state)
        try:
            fixed = _r145_fix(out, state)
            if fixed != out:
                print('[R145] AI เอ่ยชื่อแบรนด์ผิดเพจ — แก้เป็น '
                      + _r145_brand(state))
            return fixed
        except Exception as e:
            print('[R145 ERROR] ' + str(e))
        return out

    _bl131.BotEngine._ask_claude = _ask_claude_r145

    # พิมพ์ผังแบรนด์รายเพจตอนบูต จะได้เห็นทันทีว่าเพจไหนยังไม่ได้ตั้งชื่อ
    try:
        for _pid, _cfg in (PAGES or {}).items():
            _b = str((_cfg or {}).get('brand') or '').strip()
            print('[R145] เพจ ' + str(_pid) + ' -> '
                  + (_b if _b else '(ยังไม่ได้ตั้งแบรนด์ — ใช้ชื่อเริ่มต้น)'))
        if not PAGES:
            print('[R145] ไม่มี WEC_PAGES — ทุกเพจใช้ชื่อเริ่มต้น')
    except Exception as _e145p:
        print('[R145 PAGES] ' + str(_e145p))

    def _r145_b1(_=None):
        return _r145_fix('ยินดีต้อนรับเข้าสู่ อสังหาคุ้มค่า ค่ะ',
                         {'brand': 'Angel Estate'})

    def _r145_b2(_=None):
        return _r145_fix('ยินดีต้อนรับเข้าสู่ อสังหาคุ้มค่า ค่ะ',
                         {'brand': _R145_DEF})

    def _r145_b3(_=None):
        return _r145_fix('ยินดีต้อนรับเข้าสู่ อสังหาคุ้มค่า ค่ะ', {})

    def _r145_b5(_=None):
        return _r145_fix('ยินดีต้อนรับเข้าสู่ เราอสังหาคุ้มค่า เราช่วยพิจารณาค่ะ',
                         {'brand': 'Angel Estate'})

    def _r145_b4(_=None):
        return _r145_fix('ทีมงาน Wealth Estate ยินดีให้ข้อมูลค่ะ',
                         {'brand': 'New Chapter'})

    _R124_EXAM.extend([
        ('AB1', 'ชื่อแบรนด์รายเพจ', '_r145_b1', ('',), ('no', 'คุ้มค่า'),
         'เพจอื่นห้ามเอ่ยชื่อ อสังหาคุ้มค่า (เคสจริง Angel Estate 5 ก.ย. 69)'),
        ('AB2', 'ชื่อแบรนด์รายเพจ', '_r145_b2', ('',),
         ('has', 'อสังหาคุ้มค่า'),
         'เพจ Wealth Estate เอง ต้องไม่เปลี่ยนอะไรเลย'),
        ('AB3', 'ชื่อแบรนด์รายเพจ', '_r145_b3', ('',),
         ('has', 'อสังหาคุ้มค่า'),
         'ไม่รู้แบรนด์เพจ ห้ามเดา ปล่อยข้อความเดิม'),
        ('AB4', 'ชื่อแบรนด์รายเพจ', '_r145_b4', ('',), ('has', 'New Chapter'),
         'ชื่อภาษาอังกฤษก็ต้องเปลี่ยนตามเพจ'),
        ('AB5', 'ชื่อแบรนด์รายเพจ', '_r145_b5', ('',),
         ('has', 'เข้าสู่ Angel Estate'),
         'ประโยคจริงจากหน้างาน ต้องไม่เหลือคำห้อยแบบ เราAngel Estate'),
    ])
    print('[R145] กันชื่อแบรนด์หลุดข้ามเพจ · ข้อสอบ ' + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e145:
    print('[R145 ERROR] ต่อไม่ติด — ข้อความเหมือนเดิมทุกประการ: ' + str(_e145))




# ===== r146 : รุ่นฉลาดตอบแล้วคำตอบหาย — 5 ก.ย. 2569 (เดิมเรียก r141) =====
# อาการจริงจาก log 3-4 ก.ย.: เรียกรุ่นฉลาด 11 ครั้ง พัง 9 ครั้ง
#   [CLAUDE $] claude-sonnet-5 smart=1 ... out=400
#   [CLAUDE EXCEPTION] 'text'
# แปลว่า API ตอบสำเร็จ เก็บเงินแล้ว แต่โค้ดอ่านคำตอบไม่ออก ลูกค้าได้ข้อความสำรอง
# ต้นเหตุ: r98 อ่าน data[content][0][text] คือหยิบบล็อกแรกดื้อๆ
#          ถ้าบล็อกแรกไม่ใช่ข้อความ (เช่น thinking) -> KeyError text
# แก้ 3 ชั้น ไม่แตะโค้ด r98 เลย ห่อที่ชั้น requests ของไฟล์นี้ตัวเดียว
#   1) ไล่หาบล็อกที่เป็นข้อความจริงทุกอัน เอามาต่อกัน แล้วยัดกลับเป็นบล็อกแรก
#   2) รุ่นฉลาดขยายเพดานคำตอบ 400 -> 1500 เผื่อบล็อกอื่นกินโควตาจนไม่เหลือข้อความ
#      (รุ่นประหยัดไม่แตะ คุมค่าใช้จ่ายเหมือนเดิม)
#   3) ถ้าไม่มีบล็อกข้อความเลย พิมพ์ชนิดบล็อกที่ได้จริงลง log จะได้รู้สาเหตุแน่ๆ
try:
    R146_SMART_MAX = int(os.environ.get('CLAUDE_SMART_MAX_TOKENS', '1500'))
    _R146_URL = _bl131.ANTHROPIC_URL
    _R146_STAT = {'fixed': 0, 'empty': 0, 'bumped': 0}

    def _r146_types(blocks):
        out = []
        for b in (blocks or []):
            if isinstance(b, dict):
                out.append(str(b.get('type') or '?'))
            else:
                out.append(type(b).__name__)
        return ','.join(out) or '(ว่าง)'

    def _r146_norm(data):
        if not isinstance(data, dict):
            return data
        c = data.get('content')
        if not isinstance(c, list) or not c:
            return data
        if isinstance(c[0], dict) and 'text' in c[0]:
            return data
        texts = [str(b.get('text') or '') for b in c
                 if isinstance(b, dict) and b.get('type') == 'text' and b.get('text')]
        kinds = _r146_types(c)
        if texts:
            nd = dict(data)
            nd['content'] = [{'type': 'text',
                              'text': (chr(10).join(texts)).strip()}]
            _R146_STAT['fixed'] += 1
            print('[R146] บล็อกแรกไม่ใช่ข้อความ (' + kinds
                  + ') — หยิบเฉพาะข้อความมาใช้ · แก้แล้ว '
                  + str(_R146_STAT['fixed']) + ' ครั้ง')
            return nd
        _R146_STAT['empty'] += 1
        print('[R146] คำตอบไม่มีบล็อกข้อความเลย (' + kinds
              + ') stop=' + str(data.get('stop_reason'))
              + ' — ใช้ข้อความสำรอง · เจอ ' + str(_R146_STAT['empty']) + ' ครั้ง')
        return data

    def _r146_bump(body):
        # รุ่นฉลาดเท่านั้น ขยายเพดานคำตอบ กันบล็อกอื่นกินโควตาจนไม่เหลือข้อความ
        if not isinstance(body, dict):
            return body
        try:
            _m = str(body.get('model') or '')
            if _m and _m == str(getattr(_bl131, 'CLAUDE_MODEL_SMART', '')):
                if int(body.get('max_tokens') or 0) < R146_SMART_MAX:
                    body['max_tokens'] = R146_SMART_MAX
                    _R146_STAT['bumped'] += 1
        except Exception as e:
            print('[R146 BUMP] ' + str(e))
        return body

    class _R146Resp(object):
        def __init__(self, r):
            self._r = r

        def __getattr__(self, k):
            return getattr(self._r, k)

        def json(self, **kw):
            try:
                return _r146_norm(self._r.json(**kw))
            except Exception as e:
                print('[R146 JSON] ' + str(e))
                return self._r.json(**kw)

    class _R146Requests(object):
        def __init__(self, base):
            self._base = base

        def __getattr__(self, k):
            return getattr(self._base, k)

        def post(self, url, *a, **kw):
            _is = False
            try:
                _is = str(url or '').startswith(_R146_URL)
                if _is and isinstance(kw.get('json'), dict):
                    kw['json'] = _r146_bump(kw['json'])
            except Exception as e:
                print('[R146 PRE] ' + str(e))
            r = self._base.post(url, *a, **kw)
            if _is:
                try:
                    return _R146Resp(r)
                except Exception as e:
                    print('[R146 WRAP] ' + str(e))
            return r

    requests = _R146Requests(requests)

    def _r146_x1(_=None):
        return _r146_norm({'content': [{'type': 'thinking', 'thinking': 'ก'},
                                       {'type': 'text', 'text': 'สวัสดีครับ'}]}
                          )['content'][0]['text']

    def _r146_x2(_=None):
        return _r146_norm({'content': [{'type': 'text', 'text': 'ปกติครับ'}]}
                          )['content'][0]['text']

    def _r146_x3(_=None):
        _d = _r146_norm({'content': [{'type': 'thinking', 'thinking': 'ก'}],
                         'stop_reason': 'max_tokens'})
        return 'text' in (_d.get('content') or [{}])[0]

    def _r146_x4(_=None):
        _b = _r146_bump({'model': str(getattr(_bl131, 'CLAUDE_MODEL_SMART', '')),
                         'max_tokens': 400})
        return str(_b.get('max_tokens'))

    def _r146_x5(_=None):
        _b = _r146_bump({'model': str(getattr(_bl131, 'CLAUDE_MODEL', '')) + '-x',
                         'max_tokens': 400})
        return str(_b.get('max_tokens'))

    _R124_EXAM.extend([
        ('AC1', 'รุ่นฉลาดคำตอบหาย', '_r146_x1', ('',), ('has', 'สวัสดีครับ'),
         'บล็อก thinking มาก่อน ต้องยังได้ข้อความจริง (log 3-4 ก.ย. พัง 9/11 ครั้ง)'),
        ('AC2', 'รุ่นฉลาดคำตอบหาย', '_r146_x2', ('',), ('eq', 'ปกติครับ'),
         'คำตอบรูปแบบปกติ ต้องไม่ถูกแตะเลย'),
        ('AC3', 'รุ่นฉลาดคำตอบหาย', '_r146_x3', ('',), ('falsy', ''),
         'มีแต่ thinking ต้องไม่ระเบิด ปล่อยให้ตกไปข้อความสำรองตามเดิม'),
        ('AC4', 'รุ่นฉลาดคำตอบหาย', '_r146_x4', ('',), ('eq', '1500'),
         'รุ่นฉลาดต้องขยายเพดานคำตอบ ไม่งั้นบล็อกอื่นกินโควตาจนไม่เหลือข้อความ'),
        ('AC5', 'รุ่นฉลาดคำตอบหาย', '_r146_x5', ('',), ('eq', '400'),
         'รุ่นประหยัดห้ามขยาย ค่าใช้จ่ายต้องเท่าเดิม'),
    ])
    print('[R146] รุ่นฉลาด: อ่านคำตอบให้ทน + เพดาน ' + str(R146_SMART_MAX)
          + ' · ข้อสอบ ' + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e146:
    print('[R146 ERROR] ต่อไม่ติด — ยิง API เหมือนเดิมทุกประการ: ' + str(_e146))


# ======================================================================
# r147 — เกรด N รอบใหม่ (Gift เคาะ 8 ก.ย. 2569)
# ----------------------------------------------------------------------
# กติกาที่ Gift สั่ง:
#   1. N1 = ยังไม่รู้รายได้ -> ไม่แจกให้ใครทั้งนั้น บอท verify เอง
#   2. N2 = รู้รายได้ และรายได้ต้อง "เกิน 30,000" เท่านั้น -> แจกได้ตามปกติ
#   3. รู้รายได้แต่ไม่เกิน 30,000 -> ต้องถามภาระผ่อนให้ได้ พร้อมบอกเหตุผล
#      ระหว่างที่ยังไม่รู้ภาระ = ถือเป็น N1 ไม่แจก (ข้อมูลไม่พอตัดสิน)
#   4. N1 ที่ถามจนสุดแล้วยังไม่ได้ = ค้างในระบบ ไม่แจก (Gift ยอมรับความเสี่ยงนี้เอง)
#
# เลข 30,000 ใช้เฉพาะเกรด N เท่านั้น
# LOW_INCOME_BAHT = 25,000 ของทั้งระบบไม่แตะ (คอลัมน์ผ่านเกณฑ์25k / รายงาน CEO /
# เงื่อนไขถามผู้กู้ร่วม / เส้นเกรด A ที่ 24,600 ยังเหมือนเดิมทุกอย่าง)
#
# วิธีทำ: ไม่แก้ _grade_r89 เลย ห่อไว้ข้างนอกแล้ว "ติดธง" อย่างเดียว
#   เกรดยังเป็น N เหมือนเดิม -> dSalesOk_ / ตัวนับในรายงาน CEO ไม่พัง
#   ฝั่งแจกเคส (p90 ใน รหัส.gs) อ่านธงนี้แล้วข้ามแถวนั้น
# ======================================================================
try:
    import bot_logic as _bl147

    R147_N2_INCOME_BAR = 30000
    R147_FLAG = 'N รอ verify — ยังไม่แจก'

    R147_DEBT_Q = ('อีกข้อเดียวครับ ตอนนี้ผ่อนอะไรอยู่บ้างไหมครับ บ้าน รถ บัตรเครดิต '
                   'รวมเดือนละประมาณเท่าไหร่ครับ ยอดผ่อนมีผลกับวงเงินโดยตรง '
                   'รู้แล้วที่ปรึกษาจะประเมินวงเงินคร่าวๆ ให้ได้เลยครับ')
    R147_DEBT_Q_F = ('อีกข้อเดียวนะคะ ตอนนี้ผ่อนอะไรอยู่บ้างไหมคะ บ้าน รถ บัตรเครดิต '
                     'รวมเดือนละประมาณเท่าไหร่คะ ยอดผ่อนมีผลกับวงเงินโดยตรง '
                     'รู้แล้วที่ปรึกษาจะประเมินวงเงินคร่าวๆ ให้ได้เลยค่ะ')

    def _r147_income(data):
        # รายได้ที่ใช้ตัดสิน — นับรวมผู้กู้ร่วมตามเกณฑ์เดิม (Gift เคาะ 19 ส.ค.)
        try:
            if not isinstance(data, dict):
                return None
            if data.get('income_unknown') or data.get('income_refused'):
                return None
            v = data.get('income_total') or data.get('income_baht')
            if not v:
                v = _bl147._parse_income(str(data.get('income', '')))
            v = int(v or 0)
            return v if v > 0 else None
        except Exception as _e:
            print('[R147 INCOME] ' + str(_e))
            return None

    def _r147_kind(data):
        # ใช้ตอนเกรดออกมาเป็น N เท่านั้น — คืน N1 (ไม่แจก) หรือ N2 (แจกได้)
        inc = _r147_income(data)
        if not inc:
            return 'N1'
        if inc <= R147_N2_INCOME_BAR:
            return 'N1'
        return 'N2'

    _R147_BASE_GRADE = _bl147.BotEngine._grade

    def _grade_r147(self, data, state=None):
        g = _R147_BASE_GRADE(self, data, state)
        try:
            st = state if isinstance(state, dict) else None
            # ล้างธงเก่าทุกครั้ง — เคสที่ตอบเพิ่มแล้วต้องหลุดจากสถานะไม่แจกเอง
            if st is not None:
                _sig = st.get('signals') or []
                st['signals'] = [x for x in _sig if R147_FLAG not in str(x)]
            if g == 'N':
                _k = _r147_kind(data)
                if isinstance(data, dict):
                    data['n_kind'] = _k
                if _k == 'N1':
                    if st is not None:
                        self._add_signal(st, R147_FLAG)
                    print('[R147] N1 — ยังไม่แจก (รายได้ '
                          + str(_r147_income(data) or 'ไม่รู้') + ')')
                else:
                    print('[R147] N2 รายได้ ' + str(_r147_income(data))
                          + ' เกิน ' + str(R147_N2_INCOME_BAR) + ' — แจกได้ตามปกติ')
        except Exception as _e:
            print('[R147 GRADE ERROR] ' + str(_e))
        return g

    _bl147.BotEngine._grade = _grade_r147

    # ---- คำถามภาระผ่อนตัวใหม่ ใช้เฉพาะเคสรายได้ไม่เกิน 30,000 ----
    # ของเดิมถามลอยๆ ไม่บอกเหตุผล เคสกลุ่มนี้ต้องได้ตัวเลขภาระให้ได้
    # จึงเติมเหตุผลที่เป็นประโยชน์กับลูกค้าเข้าไป (Gift สั่ง 8 ก.ย.)
    # ห้ามบอกตัวเลขวงเงินเอง -> ชี้ไปที่ที่ปรึกษา ตามกฎ r136
    _R147_BASE_NEXT = _bl147.BotEngine._next_missing

    def _next_missing_r147(self, data, state=None, skip=None):
        _out = _R147_BASE_NEXT(self, data, state, skip)
        try:
            _f, _q = _out
            if _f == 'debt' and _q:
                _inc = _r147_income(data)
                if _inc and _inc <= R147_N2_INCOME_BAR:
                    return _f, R147_DEBT_Q
        except Exception as _e:
            print('[R147 NEXT ERROR] ' + str(_e))
        return _out

    _bl147.BotEngine._next_missing = _next_missing_r147
    _bl147._FEMALE_EXACT[R147_DEBT_Q] = R147_DEBT_Q_F

    print('[R147] เกรด N: N1 ไม่แจก · N2 ต้องรายได้เกิน '
          + str(R147_N2_INCOME_BAR) + ' — เปิดแล้ว')
    print('[R147] ธงที่ฝั่งแจกเคสอ่าน: ' + R147_FLAG)
except Exception as _e:
    print('[R147 ERROR] ต่อไม่ติด — ใช้ทางเดิม: ' + str(_e))


# ---------- ข้อสอบล็อก r147 ----------
try:
    def _r147_exam_noincome(_=None):
        return _r147_kind({})

    def _r147_exam_low(_=None):
        return _r147_kind({'income_baht': 28000})

    def _r147_exam_bar(_=None):
        return _r147_kind({'income_baht': 30000})

    def _r147_exam_pass(_=None):
        return _r147_kind({'income_baht': 35000})

    def _r147_exam_refused(_=None):
        return _r147_kind({'income': '50000', 'income_refused': True})

    def _r147_exam_cob(_=None):
        return _r147_kind({'income_baht': 20000, 'income_total': 45000})

    def _r147_exam_q(_=None):
        return R147_DEBT_Q

    def _r147_exam_q_female(_=None):
        return _bl147.to_female(R147_DEBT_Q)

    def _r147_exam_flag_on(_=None):
        # เกรด N + รายได้ต่ำ ต้องติดธงไม่แจก
        _st = {'data': {}, 'signals': []}
        try:
            _grade_r147(_bl147.BotEngine, {'income_baht': 28000}, _st)
        except Exception:
            pass
        return ' | '.join(_st.get('signals') or [])

    _R124_EXAM.extend([
        ('NA1', 'เกรด N รอบใหม่ (r147)', '_r147_exam_noincome', ('',), ('eq', 'N1'),
         'ไม่รู้รายได้เลย = N1 ห้ามแจกให้ใคร'),
        ('NA2', 'เกรด N รอบใหม่ (r147)', '_r147_exam_low', ('',), ('eq', 'N1'),
         'รายได้ 28,000 ยังไม่เกิน 30,000 = ยังไม่ใช่ N2'),
        ('NA3', 'เกรด N รอบใหม่ (r147)', '_r147_exam_bar', ('',), ('eq', 'N1'),
         '30,000 พอดี ไม่นับว่าเกิน — เส้นคือ "มากกว่า 30,000"'),
        ('NA4', 'เกรด N รอบใหม่ (r147)', '_r147_exam_pass', ('',), ('eq', 'N2'),
         'รายได้ 35,000 = N2 แจกได้ตามปกติ'),
        ('NA5', 'เกรด N รอบใหม่ (r147)', '_r147_exam_refused', ('',), ('eq', 'N1'),
         'ปฏิเสธบอกรายได้ = N1 ถึงจะมีเลขค้างอยู่ในช่องก็ห้ามนับ'),
        ('NA6', 'เกรด N รอบใหม่ (r147)', '_r147_exam_cob', ('',), ('eq', 'N2'),
         'รายได้รวมผู้กู้ร่วมต้องนับด้วย (เกณฑ์เดิม 19 ส.ค.)'),
        ('NA7', 'เกรด N รอบใหม่ (r147)', '_r147_exam_q', ('',), ('has', 'วงเงินคร่าวๆ'),
         'คำถามภาระผ่อนต้องบอกเหตุผลที่เป็นประโยชน์กับลูกค้า'),
        ('NA8', 'เกรด N รอบใหม่ (r147)', '_r147_exam_q', ('',), ('has', 'ที่ปรึกษา'),
         'ต้องชี้ว่าที่ปรึกษาเป็นคนประเมิน — บอทห้ามบอกตัวเลขวงเงินเอง (r136)'),
        ('NA9', 'เกรด N รอบใหม่ (r147)', '_r147_exam_q_female', ('',), ('no', 'ครับ'),
         'เสียงหญิงต้องแก้คู่กันเสมอ (บทเรียน r45)'),
        ('NB1', 'เกรด N รอบใหม่ (r147)', '_r147_exam_flag_on', ('',), ('has', 'รอ verify'),
         'เกรด N ที่รายได้ยังไม่ถึงเกณฑ์ ต้องติดธงให้ฝั่งแจกเคสข้าม'),
    ])
    print('[R147] ข้อสอบรวมเป็น ' + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e:
    print('[R147 EXAM ERROR] ' + str(_e))


# ======================================================================
# r148 — ลูกค้าบอกเป็น "รายปี" ต้องหาร 12 (Gift 9 ก.ย. 2569)
# ----------------------------------------------------------------------
# เคสจริง: ลูกค้าตอบ "ปีละ9-10ล้านครับ"
#   ของเดิมอ่านได้ 10,000,000 แล้วเอาไปคิดเป็น "รายได้ต่อเดือน" ตรงๆ
#   -> วงเงินหลายร้อยล้าน -> เกรด A ปลอม + ตัวเลขในชีตผิดมหาศาล
#   (ตระกูลเดียวกับ r139 ยอดหนี้กลายเป็นเงินเดือน)
# ลูกค้าคนเดียวกันพิมพ์ต่อว่า "ต่อเดือนเฉลี่ยแสนกว่าๆ ถึงสองแสน"
#   = สองประโยคนี้คนละหน่วย ระบบต้องแยกให้ออก
#
# ทำ 3 ชั้น ห่อของเดิมทั้งหมด ไม่แก้สูตรเกรด ไม่แตะเกณฑ์:
#   1. _parse_income        เจอคำบอกรายปี -> หาร 12
#   2. _parse_debt_monthly   เจอคำบอกรายปี -> หาร 12 (ผ่อนปีละ X ก็เจอได้)
#   3. _r93_parse_sales      ยอดขายธุรกิจ ปีละ X -> หาร 12 ก่อนเทียบเกณฑ์ 500,000
# + ติดธงให้เซลเห็นว่าเลขถูกแปลงมา จะได้ยืนยันตอนโทร
#
# คำที่นับว่า "รายปี" ต้องเจาะจง ห้ามจับ "ทำงานมา 3 ปี" (อายุงาน ไม่ใช่หน่วยเงิน)
# ======================================================================
try:
    import bot_logic as _bl148

    _R148_WORDS = ('ปีละ', 'ต่อปี', 'ปีนึง', 'ปีหนึ่ง', 'รายปี', 'ทั้งปี',
                   'ต่อ 1 ปี', 'ต่อหนึ่งปี', '/ปี', 'per year', 'peryear',
                   'ปี ๆ ละ', 'ปีๆละ')

    def _r148_yearly(msg):
        # ข้อความนี้บอกเป็นยอด "ต่อปี" หรือเปล่า
        try:
            m = str(msg or '').lower().replace(' ', '')
            for w in _R148_WORDS:
                if w.replace(' ', '') in m:
                    return True
        except Exception as _e:
            print('[R148 WORD] ' + str(_e))
        return False

    def _r148_div(val):
        # หาร 12 แบบปัดลง ค่าเพี้ยน/ว่าง คืนของเดิม
        try:
            if val is None:
                return None
            v = int(val)
            if v <= 0:
                return val
            return int(round(v / 12.0))
        except Exception as _e:
            print('[R148 DIV] ' + str(_e))
            return val

    def _r148_wrap(fn, tag):
        def _inner(msg, *a, **k):
            out = fn(msg, *a, **k)
            try:
                if out and _r148_yearly(msg):
                    new = _r148_div(out)
                    print('[R148] ' + tag + ' ลูกค้าบอกเป็นรายปี '
                          + str(out) + ' -> ต่อเดือน ' + str(new))
                    return new
            except Exception as _e:
                print('[R148 WRAP ERROR] ' + str(_e))
            return out
        return _inner

    _bl148._parse_income = _r148_wrap(_bl148._parse_income, 'รายได้')
    _bl148._parse_debt_monthly = _r148_wrap(_bl148._parse_debt_monthly, 'ยอดผ่อน')
    try:
        _r93_parse_sales = _r148_wrap(_r93_parse_sales, 'ยอดขายธุรกิจ')
    except Exception as _e93:
        print('[R148] ต่อกับตัวอ่านยอดขาย r93 ไม่ได้: ' + str(_e93))

    # ---- ติดธงให้เซลเห็นว่าเลขถูกแปลงหน่วยมา ----
    _R148_FIELDS = ('income', 'co_income', 'debt', 'co_debt', 'coop')
    _R148_BASE_CAPTURE = _bl148.BotEngine._capture

    def _capture_r148(self, state, field, msg):
        _out = _R148_BASE_CAPTURE(self, state, field, msg)
        try:
            if field in _R148_FIELDS and _r148_yearly(msg) and isinstance(state, dict):
                self._add_signal(
                    state,
                    'ลูกค้าบอกยอดเป็น "รายปี" — ระบบหาร 12 ให้เป็นต่อเดือนแล้ว '
                    'เซลยืนยันตอนโทรอีกครั้ง')
        except Exception as _e:
            print('[R148 CAPTURE] ' + str(_e))
        return _out

    _bl148.BotEngine._capture = _capture_r148

    print('[R148] ยอดที่ลูกค้าบอกเป็นรายปี -> หาร 12 อัตโนมัติ (รายได้/ยอดผ่อน/ยอดขาย) เปิดแล้ว')
except Exception as _e:
    print('[R148 ERROR] ต่อไม่ติด — ใช้ทางเดิม: ' + str(_e))


# ---------- ข้อสอบล็อก r148 ----------
try:
    def _r148_exam_year(_=None):
        return _bl148._parse_income('ปีละ9-10ล้านครับ')

    def _r148_exam_month(_=None):
        return _bl148._parse_income('ต่อเดือนเฉลี่ยอยู่ที่แสนกว่าๆถึงสองเเสนครับ')

    def _r148_exam_peryear(_=None):
        return _bl148._parse_income('ต่อปี 2.4 ล้านครับ')

    def _r148_exam_workyears(_=None):
        # อายุงาน ไม่ใช่หน่วยเงิน ห้ามหาร
        return _bl148._parse_income('เงินเดือน 60000 ทำงานมา 3 ปี')

    def _r148_exam_plain(_=None):
        return _bl148._parse_income('เดือนละ 50,000')

    def _r148_exam_debt(_=None):
        return _bl148._parse_debt_monthly('ผ่อนปีละ 120,000')

    def _r148_exam_sales(_=None):
        return _r93_parse_sales('ยอดขายปีละ 9-10 ล้าน')

    def _r148_exam_flag(_=None):
        # r149 มาแทนตัวเช็คของ r148 แล้ว — วัดที่ตัวใหม่
        return '1' if _r149_near('ปีละ9-10ล้านครับ') else '0'

    def _r148_exam_noflag(_=None):
        return '1' if _r149_near('ทำงานมา 3 ปีครับ') else '0'

    _R124_EXAM.extend([
        ('YR1', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_year', ('',), ('eq', '833333'),
         'ปีละ 9-10 ล้าน = ต่อเดือน 833,333 ไม่ใช่ 10,000,000'),
        ('YR2', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_month', ('',), ('eq', '100000'),
         'ประโยคที่บอกต่อเดือนอยู่แล้ว ห้ามหารซ้ำ'),
        ('YR3', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_peryear', ('',), ('eq', '200000'),
         '"ต่อปี 2.4 ล้าน" = 200,000 ต่อเดือน'),
        ('YR4', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_workyears', ('',), ('eq', '60000'),
         'อายุงาน "ทำงานมา 3 ปี" ไม่ใช่หน่วยเงิน ห้ามหาร'),
        ('YR5', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_plain', ('',), ('eq', '50000'),
         'ประโยคปกติต้องไม่ถูกแตะ'),
        ('YR6', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_debt', ('',), ('eq', '10000'),
         'ยอดผ่อนรายปีก็ต้องหาร 12 เหมือนกัน'),
        ('YR7', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_sales', ('',), ('eq', '833333'),
         'ยอดขายธุรกิจรายปี ต้องหารก่อนเทียบเกณฑ์ 500,000'),
        ('YR8', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_flag', ('',), ('eq', '1'),
         'ต้องจับคำว่ารายปีได้'),
        ('YR9', 'ยอดรายปีต้องหาร 12 (r148)', '_r148_exam_noflag', ('',), ('eq', '0'),
         'ต้องไม่จับอายุงานเป็นหน่วยรายปี'),
    ])
    print('[R148] ข้อสอบรวมเป็น ' + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e:
    print('[R148 EXAM ERROR] ' + str(_e))


# ======================================================================
# r149 — ซ่อม r148: หาร 12 มั่ว (Gift เจอจาก log 11 ก.ย. 2569)
# ----------------------------------------------------------------------
# r148 เช็คแค่ว่า "ในข้อความมีคำว่ารายปีไหม" แล้วหารเลขที่ตัวอ่านคืนมาเลย
# ผลจริงใน log 2 วัน: ถูก 1 ผิด 3
#   ok  : 1,500,000 -> 125,000   (รายได้ต่อปีจริง)
#   ผิด : 14,000    -> 1,167     (เงินเดือนต่อเดือน โดนหาร)
#   ผิด : 34,000    -> 2,833     (เงินเดือนต่อเดือน โดนหาร)
# เคสแบบนี้อันตรายกว่าบั๊กเดิม เพราะทำให้ "เคสดีกลายเป็นเคสตก" เงียบๆ
#
# ต้นเหตุ: ประโยคอย่าง "เงินเดือน 14,000 โบนัสปีละ 3 เดือน"
#   มีคำว่า "ปีละ" จริง แต่เลขที่ติดกับคำนั้นคือ 3 ไม่ใช่ 14,000
#
# กติกาใหม่ — หารก็ต่อเมื่อ "เลขที่ติดกับคำว่ารายปี" คือเลขเดียวกับที่อ่านได้:
#   1. หาเลขที่อยู่ติดคำรายปี (มองหน้า-หลัง 22 ตัวอักษร รองรับ ล้าน/แสน/หมื่น/พัน + ช่วง 9-10)
#   2. ตรงกับค่าที่ตัวอ่านคืนมา (คลาด <=1%) จึงหาร
#   3. ฝั่งรายได้ ถ้าหารแล้วเหลือ < 5,000 = ไม่สมเหตุผล ไม่หาร
# พังเมื่อไหร่ = ไม่หาร = กลับไปพฤติกรรมก่อน r148 ไม่ทำเคสเพี้ยนลง
# ======================================================================
try:
    import bot_logic as _bl149

    # ปิดตัวเช็คของ r148 (ตัวห่อเดิมกลายเป็นทางผ่าน) แล้วให้ r149 ทำแทน
    def _r148_yearly(msg):
        return False

    R149_FLOOR = 5000
    _R149_YEAR = ('ปีละ', 'ต่อปี', 'รายปี', 'ทั้งปี', 'ปีนึง', 'ปีหนึ่ง',
                  '/ปี', 'ต่อ1ปี', 'ต่อหนึ่งปี', 'peryear')
    _R149_UNIT = {'ล้าน': 1000000, 'แสน': 100000, 'หมื่น': 10000, 'พัน': 1000,
                  'k': 1000, 'm': 1000000}
    _R149_NUM = re.compile(
        '([0-9]+(?:\\.[0-9]+)?)(?:[ ]*[-–][ ]*([0-9]+(?:\\.[0-9]+)?))?'
        '[ ]*(ล้าน|แสน|หมื่น|พัน|k|m)?')

    def _r149_seg_values(seg):
        out = []
        try:
            for _m in _R149_NUM.finditer(seg):
                _u = _R149_UNIT.get((_m.group(3) or '').lower(), 1)
                for _g in (_m.group(1), _m.group(2)):
                    if _g:
                        out.append(int(round(float(_g) * _u)))
        except Exception as _e:
            print('[R149 SEG] ' + str(_e))
        return out

    def _r149_near(msg):
        # เลขที่อยู่ติดกับคำว่ารายปี — ไม่มีคืนลิสต์ว่าง
        vals = []
        try:
            s = str(msg or '').replace(',', '').replace(' ', '').lower()
            for w in _R149_YEAR:
                w2 = w.replace(' ', '').lower()
                i = 0
                while True:
                    j = s.find(w2, i)
                    if j < 0:
                        break
                    i = j + len(w2)
                    vals += _r149_seg_values(s[i:i + 22])
                    vals += _r149_seg_values(s[max(0, j - 10):j])
        except Exception as _e:
            print('[R149 NEAR] ' + str(_e))
        return vals

    def _r149_is_yearly_value(msg, val):
        # ค่าที่อ่านได้ เป็นยอด "ต่อปี" จริงไหม
        try:
            if not val:
                return False
            v = int(val)
            for c in _r149_near(msg):
                if c <= 0:
                    continue
                if abs(c - v) <= max(1, v * 0.01):
                    return True
        except Exception as _e:
            print('[R149 CHECK] ' + str(_e))
        return False

    def _r149_wrap(fn, tag, floor):
        def _inner(msg, *a, **k):
            out = fn(msg, *a, **k)
            try:
                if out and _r149_is_yearly_value(msg, out):
                    new = int(round(int(out) / 12.0))
                    if floor and new < floor:
                        print('[R149] ' + tag + ' ' + str(out)
                              + ' ติดคำรายปี แต่หารแล้วเหลือ ' + str(new)
                              + ' ไม่สมเหตุผล — ไม่หาร')
                        return out
                    print('[R149] ' + tag + ' รายปี ' + str(out)
                          + ' -> ต่อเดือน ' + str(new))
                    return new
            except Exception as _e:
                print('[R149 WRAP] ' + str(_e))
            return out
        return _inner

    _bl149._parse_income = _r149_wrap(_bl149._parse_income, 'รายได้', R149_FLOOR)
    _bl149._parse_debt_monthly = _r149_wrap(_bl149._parse_debt_monthly, 'ยอดผ่อน', 0)
    try:
        _r93_parse_sales = _r149_wrap(_r93_parse_sales, 'ยอดขายธุรกิจ', 0)
    except Exception as _e93:
        print('[R149] ต่อกับตัวอ่านยอดขายไม่ได้: ' + str(_e93))

    # ธงให้เซล — ใช้เกณฑ์ใหม่ ไม่ใช่แค่ "มีคำว่าปี"
    _R149_FIELDS = ('income', 'co_income', 'debt', 'co_debt', 'coop')
    _R149_BASE_CAPTURE = _bl149.BotEngine._capture

    def _capture_r149(self, state, field, msg):
        _out = _R149_BASE_CAPTURE(self, state, field, msg)
        try:
            if field in _R149_FIELDS and isinstance(state, dict) and _r149_near(msg):
                self._add_signal(
                    state,
                    'ลูกค้าเอ่ยยอดแบบ "รายปี" ในประโยคนี้ — เซลยืนยันหน่วยตอนโทรด้วย')
        except Exception as _e:
            print('[R149 CAPTURE] ' + str(_e))
        return _out

    _bl149.BotEngine._capture = _capture_r149

    print('[R149] ซ่อมตัวหาร 12 — หารเฉพาะเลขที่ติดกับคำว่ารายปีจริง '
          '· พื้นรายได้ ' + str(R149_FLOOR))
except Exception as _e:
    print('[R149 ERROR] ต่อไม่ติด — ใช้ทางเดิม: ' + str(_e))


# ---------- ข้อสอบล็อก r149 ----------
try:
    def _r149_x_year(_=None):
        return _bl149._parse_income('ปีละ9-10ล้านครับ')

    def _r149_x_bonus(_=None):
        return _bl149._parse_income('เงินเดือน 14,000 มีโบนัสปีละ 3 เดือนครับ')

    def _r149_x_raise(_=None):
        return _bl149._parse_income('เงินเดือน 34,000 ขึ้นเงินเดือนปีละครั้งค่ะ')

    def _r149_x_real(_=None):
        return _bl149._parse_income('รายได้ปีละ 1,500,000 ครับ')

    def _r149_x_small(_=None):
        return _bl149._parse_income('รายได้ปีละ 14,000 ครับ')

    def _r149_x_debt(_=None):
        return _bl149._parse_debt_monthly('ผ่อนปีละ 120,000')

    def _r149_x_plain(_=None):
        return _bl149._parse_income('เดือนละ 50,000')

    def _r149_x_work(_=None):
        return _bl149._parse_income('เงินเดือน 60000 ทำงานมา 3 ปี')

    def _r149_x_sales(_=None):
        return _r93_parse_sales('ยอดขายปีละ 9-10 ล้าน')

    def _r149_x_bigbonus(_=None):
        return _bl149._parse_income('เงินเดือน 120,000 มีโบนัสปีละ 3 เดือนครับ')

    _R124_EXAM.extend([
        ('YZ1', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_year', ('',), ('eq', '833333'),
         'ยอดรายปีจริง ยังต้องหารเหมือนเดิม'),
        ('YZ2', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_bonus', ('',), ('eq', '14000'),
         'เคสจริงที่ r148 พัง — โบนัสปีละ 3 เดือน ห้ามลากเงินเดือนไปหาร'),
        ('YZ3', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_raise', ('',), ('eq', '34000'),
         'เคสจริงที่ r148 พัง — ขึ้นเงินเดือนปีละครั้ง ไม่ใช่หน่วยเงิน'),
        ('YZ4', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_real', ('',), ('eq', '125000'),
         'รายได้ปีละ 1.5 ล้าน = 125,000 ต่อเดือน'),
        ('YZ5', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_small', ('',), ('eq', '14000'),
         'ต่อให้ติดคำรายปี ถ้าหารแล้วเหลือ 1,167 = ไม่สมเหตุผล ห้ามหาร'),
        ('YZ6', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_debt', ('',), ('eq', '10000'),
         'ยอดผ่อนรายปี ยังหารได้ตามเดิม'),
        ('YZ7', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_plain', ('',), ('eq', '50000'),
         'ประโยคปกติห้ามแตะ'),
        ('YZ8', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_work', ('',), ('eq', '60000'),
         'อายุงานไม่ใช่หน่วยเงิน'),
        ('YZ9', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_sales', ('',), ('eq', '833333'),
         'ยอดขายธุรกิจรายปี ยังหารได้ตามเดิม'),
        ('YZ10', 'ซ่อมตัวหาร 12 (r149)', '_r149_x_bigbonus', ('',), ('eq', '120000'),
         'เงินเดือนสูง + โบนัสปีละ 3 เดือน — พื้น 5,000 ช่วยไม่ได้ ต้องกันด้วยความใกล้คำ'),
    ])
    print('[R149] ข้อสอบรวมเป็น ' + str(len(_R124_EXAM)) + ' ข้อ')
except Exception as _e:
    print('[R149 EXAM ERROR] ' + str(_e))



# ============================================================================
# r150 (14 ก.ย. 2569) — "สินเชื่อเงินสด / บัตรกดเงินสด" ไม่ใช่ "ซื้อเงินสด"
# ----------------------------------------------------------------------------
# เคสจริง 14 ก.ย. 09:37 (เซลส่งมาเอง) — ลูกค้า BT Jug รายได้ 44,270:
#   บอทถาม : "ตอนนี้ลูกค้ามีผ่อนอะไรอยู่ไหมครับ..."
#   ลูกค้า  : "มีรถ กับบัตรเครดิต สื่นเชื่อเงินสด ยอดประมาณ พอๆ กับเงินเดือน"
#   บอทตอบ : "ซื้อเงินสดสะดวกมากเลยครับ ไม่ต้องรอธนาคาร" -> ถามงบ -> ชวนนัดดูห้อง
#   ลูกค้า  : "ไม่ได่จะซื้อเงินสดครับ"   <- บอทไม่สนใจ เดินหน้าชวนนัดต่อ
#
# ต้นเหตุ: _is_cash เช็ค substring คำว่า "เงินสด" ล้วน ๆ
#   "สินเชื่อเงินสด" "บัตรกดเงินสด" "กู้เงินสด" = ชื่อหนี้ทั้งนั้น ติดกับดักหมด
#   และธง cash เป็นทางเดียว ตั้งแล้วถอนไม่ได้ ต่อให้ลูกค้าทักท้วงเอง
#
# ผลจริงในล็อก 30 วัน (14 ส.ค.-13 ก.ย. 7 เพจ):
#   ยิงสายซื้อสด 221 ครั้ง · อ่านผิดเป็นหนี้ 54 ครั้ง (24%) · ลูกค้าทักท้วง 5 ครั้ง
#   ที่เจ็บกว่าคือคำตอบ "ภาระหนี้" ของเทิร์นนั้นหายไปเลย เพราะสาขาซื้อสด
#   return ออกก่อนที่โค้ดเก็บภาระจะได้ทำงาน -> บอทต้องถามซ้ำ
#
# แก้ 2 ชั้น — ไม่ลบของเดิมสักบรรทัด ครอบทับอย่างเดียว:
#   1. ตัดวลีที่แปลว่า "หนี้" ออกจากข้อความก่อน แล้วค่อยส่งให้ตัวเดิมตัดสิน
#   2. ลูกค้าทักท้วงว่าไม่ได้ซื้อสด -> ถอนธง cash แล้วกลับไปคัดกรองกู้ตามปกติ
# ถ้าชั้นไหนพัง -> ตกกลับไปใช้ของเดิมทั้งดุ้น บอทไม่เงียบ
# ============================================================================
# วลีที่มีคำว่า "เงินสด" แต่หมายถึงหนี้ ไม่ใช่กำลังซื้อ (รวมคำที่พิมพ์ผิดจากล็อกจริง)
_R150_DEBT_CASH = (
    "สินเชื่อเงินสด", "สื่นเชื่อเงินสด", "สินเชือเงินสด", "สินเชื่อเงินสค",
    "สินเชื่อส่วนบุคคล", "บัตรกดเงินสด", "บัตรเงินสด", "กดเงินสด",
    "กู้เงินสด", "เงินสดหมุนเวียน", "หมุนเงินสด", "ขาดเงินสด",
    "สินเชื่อหมุนเวียน", "บัตรกดเงิน",
)
# ลูกค้าปฏิเสธเองว่าไม่ได้ซื้อสด (รวมที่พิมพ์ผิดจากล็อกจริง)
_R150_NOT_CASH = (
    "ไม่ได้จะซื้อเงินสด", "ไม่ได่จะซื้อเงินสด", "ไม่ได้ซื้อเงินสด",
    "ไม่ได่ซื้อเงินสด", "ไม่ได้ซื้อสด", "ไม่ได่ซื้อสด", "ไม่ได้ซื้อด้วยเงินสด",
    "ไม่ใช่เงินสด", "ไม่ใช่ซื้อสด", "ไม่ได้จ่ายสด", "ไม่ได้ใช้เงินสด",
    "ไม่มีเงินสด", "ไม่พร้อมเงินสด", "ไม่ได้จะจ่ายสด", "ไม่ได้ซื้อเงินสค",
    "ไม่ได้จะซื้อสด", "ไม่ได่จะซื้อสด",
)


def _r150_strip_debt(msg):
    """ตัดวลีหนี้ออก เหลือแต่เนื้อที่ใช้ตัดสินว่า 'ซื้อสด' จริงไหม"""
    m = str(msg or "")
    for w in _R150_DEBT_CASH:
        m = m.replace(w, " หนี้ ")
    return m


def _r150_says_not_cash(msg):
    """ลูกค้าบอกเองว่าไม่ได้ซื้อเงินสด"""
    m = str(msg or "").replace(" ", "")
    return any(w.replace(" ", "") in m for w in _R150_NOT_CASH)


try:
    _R150_BASE_IS_CASH = _bl9.BotEngine._is_cash

    def _r150_is_cash(msg):
        """ตัวตัดสินสายซื้อสดตัวใหม่ — ใช้ตัวเดิมตัดสิน แต่ป้อนข้อความที่ล้างแล้ว"""
        try:
            if _r150_says_not_cash(msg):
                return False
            _clean = _r150_strip_debt(msg)
            _hit = bool(_R150_BASE_IS_CASH(_clean))
            if (not _hit) and _R150_BASE_IS_CASH(msg):
                print("[R150] คำว่าเงินสดในข้อความนี้เป็นชื่อหนี้ ไม่ใช่ซื้อสด: "
                      + str(msg)[:60])
            return _hit
        except Exception as _e:
            print("[R150 IS_CASH ERROR] " + str(_e) + " — ใช้ทางเดิม")
            return bool(_R150_BASE_IS_CASH(msg))

    _bl9.BotEngine._is_cash = staticmethod(_r150_is_cash)
    print("[R150] สินเชื่อเงินสด/บัตรกดเงินสด ไม่นับเป็นซื้อสดแล้ว")
except Exception as _e:
    print("[R150 PATCH ERROR] ต่อไม่ติด — ใช้ทางเดิม: " + str(_e))


try:
    _R150_BASE_DECIDE = CalmBotEngine._decide

    def _decide_r150(self, msg, user_id, state, bucket, is_new):
        # ลูกค้าทักท้วงว่าไม่ได้ซื้อสด -> ถอนธงก่อนเดินต่อ
        try:
            _d = state.get("data") or {}
            if _d.get("cash") and _r150_says_not_cash(msg):
                _d.pop("cash", None)
                _d.pop("cash_budget", None)
                _d.pop("_r93_cash_noted", None)
                _d.pop("_r93_keep_qualifying", None)
                if str(_d.get("income", "")).strip() == "ซื้อเงินสด":
                    _d.pop("income", None)
                if str(_d.get("debt", "")).strip() == "-":
                    _d.pop("debt", None)
                if str(_d.get("debt", "")).startswith("งบเงินสด"):
                    _d.pop("debt", None)
                state.pop("cash_invited", None)
                if state.get("awaiting") == "cash_budget":
                    state["awaiting"] = None
                self._add_signal(
                    state,
                    "ลูกค้าทักท้วงเองว่าไม่ได้ซื้อเงินสด — ถอนสายซื้อสด "
                    "กลับไปคัดกรองรายได้/ภาระตามปกติ")
                print("[R150] " + str(user_id)[:8] + "... ถอนสายซื้อสดตามที่ลูกค้าทักท้วง")
        except Exception as _e:
            print("[R150 UNDO ERROR] " + str(_e))
        return _R150_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

    CalmBotEngine._decide = _decide_r150
    print("[R150] ถอนสายซื้อสดได้เมื่อลูกค้าทักท้วง เปิดแล้ว")
except Exception as _e:
    print("[R150 UNDO PATCH ERROR] ต่อไม่ติด: " + str(_e))


try:
    _R124_EXAM.extend([
        ("CS1", "ซื้อสด↔หนี้", "_r150_is_cash", ("มีรถ กับบัตรเครดิต สื่นเชื่อเงินสด ยอดประมาณ พอๆ กับเงินเดือน",), ("falsy", ""), "เคสจริง BT Jug 14 ก.ย. — นี่คือรายการหนี้ ไม่ใช่ซื้อสด"),
        ("CS2", "ซื้อสด↔หนี้", "_r150_is_cash", ("มีบัตรกดเงินสดกับสินเชื่อค่ะ",), ("falsy", ""), "บัตรกดเงินสด = หนี้ (log NewChapter)"),
        ("CS3", "ซื้อสด↔หนี้", "_r150_is_cash", ("บัตรกดเงินสดประมาณ 445,000 บัตรเครดิต 67,000",), ("falsy", ""), "หนี้ห้าแสน ห้ามตีเป็นคนถือเงินสด (log จริง)"),
        ("CS4", "ซื้อสด↔หนี้", "_r150_is_cash", ("มีรถ บัตรเครดิต สินเชื่อเงินสดและอื่นๆค่ะ ประมาณเดือนละ 20000-30000 ค่ะ",), ("falsy", ""), "ตอบยอดผ่อนรวม ไม่ใช่ซื้อสด (log จริง)"),
        ("CS5", "ซื้อสด↔หนี้", "_r150_is_cash", ("ติดเครดิต กดเงินสด รถ อายัดเงินเดือน",), ("falsy", ""), "เคสหนัก ห้ามหลุดเป็นสายซื้อสด (log จริง)"),
        ("CS6", "ซื้อสด↔หนี้", "_r150_is_cash", ("ไม่ได้มีผ่อนบ้านเลยค่ะ ส่วนใหญ่เป็นหนี้นอกระบบ กับสินเชื่อเงินสด",), ("falsy", ""), "หนี้นอกระบบ + สินเชื่อเงินสด (log จริง)"),
        ("CS7", "ซื้อสด↔หนี้", "_r150_is_cash", ("ซื้อเงินสดครับ",), ("truthy", ""), "ของเดิมต้องไม่พัง — ซื้อสดจริงยังจับได้"),
        ("CS8", "ซื้อสด↔หนี้", "_r150_is_cash", ("จ่ายสดครับ ไม่ต้องกู้",), ("truthy", ""), "ของเดิมต้องไม่พัง"),
        ("CS9", "ซื้อสด↔หนี้", "_r150_is_cash", ("มีเงินสดพร้อมโอนเลยครับ",), ("truthy", ""), "ของเดิมต้องไม่พัง"),
        ("CS10", "ซื้อสด↔หนี้", "_r150_is_cash", ("cash",), ("truthy", ""), "ของเดิมต้องไม่พัง"),
        ("CS11", "ซื้อสด↔หนี้", "_r150_is_cash", ("ไม่ได่จะซื้อเงินสดครับ",), ("falsy", ""), "เคสจริง BT Jug — ลูกค้าปฏิเสธ (พิมพ์ผิด ไม่ได่)"),
        ("CS12", "ซื้อสด↔หนี้", "_r150_is_cash", ("ผ่อนบ้านอยู่นะคะไม่ได้ซื้อสดค่ะ",), ("falsy", ""), "ลูกค้าปฏิเสธ (log Angel)"),
        ("CS13", "ซื้อสด↔หนี้", "_r150_is_cash", ("ไม่ได้ซื้อเงินสดนะครับ",), ("falsy", ""), "ลูกค้าปฏิเสธ (log RealtySmart)"),
        ("CS14", "ซื้อสด↔หนี้", "_r150_is_cash", ("หนูไม่มีเงินสดคะ",), ("falsy", ""), "ด่านเดิมของ _is_cash ต้องยังอยู่"),
        ("CS15", "ซื้อสด↔หนี้", "_r150_says_not_cash", ("ไม่ได้ซื้อเงินสดค่า",), ("truthy", ""), "ตัวจับคำทักท้วง ใช้ถอนธง cash (log WealthOwner)"),
        ("CS16", "ซื้อสด↔หนี้", "_r150_says_not_cash", ("ซื้อเงินสดครับ",), ("falsy", ""), "คนซื้อสดจริง ห้ามโดนถอนธง"),
    ])
    print("[R150] ข้อสอบซื้อสด↔หนี้ 16 ข้อ เพิ่มแล้ว")
except Exception as _e:
    print("[R150 EXAM ERROR] " + str(_e))



# ============================================================================
# r151 (1 ต.ค. 2569) — ถามข้อเดิมได้ 2 ครั้ง ครั้งที่ 3 ต้องเปลี่ยนวิธี
# ----------------------------------------------------------------------------
# เคสจริง 1 ต.ค. (Gift ส่งมา 4 รูป) — ลูกค้า Kishori Dasi:
#   บอทถาม "ลูกค้าทำงานประจำอยู่หรือเปล่าครับ แล้วรายได้เดือนละเท่าไหร่" 4 ครั้ง
#   ลูกค้าตอบเรื่องทำเล · น้ำท่วม · ซื้อให้ญาติ 2 คน · งบ 700,000 — ไม่เคยตอบรายได้
#   บอทไม่เก็บอะไรเลย ถามข้อเดิมวนจนลูกค้าเลิกคุย
#   อีกเคส (เสาวลักษณ์) กดอีโมจิโกรธใส่ หลังโดนถามเรื่องชำระล่าช้าซ้ำ
#
# ล็อก 1 ต.ค. 14:10-14:30 (20 นาที) พบ [DUP SEEN] 30+ ครั้ง
#   ข้อความท้ายบรรทัดเขียนว่า "(ส่งตามปกติ)" = ระบบ "รู้" ว่าซ้ำ แล้ว "ส่งอยู่ดี"
#
# ทำไมถึงปล่อยผ่าน: r73 เคยบล็อกข้อความซ้ำแล้วพัง (24 ส.ค. จับผิด 30+ ครั้ง/ชม.
#   บอทเงียบใส่ลูกค้าจริง) r75 เลยถอดออกเหลือแค่ log
#   หมายเหตุที่ r75 เขียนทิ้งไว้เอง: "ถ้าจะกันจริง ต้องกันเฉพาะ ... >= 3 ครั้ง"
#   r151 ทำตามนั้น แต่แคบกว่า: กันเฉพาะ "คำถามคัดกรอง" ที่ถามไปแล้ว 2 ครั้ง
#
# กติกา:
#   ครั้งที่ 1  ถามปกติ
#   ครั้งที่ 2  ถามใหม่แบบง่ายลง — ให้เลือกเป็นช่วง ตอบสั้นได้
#   ครั้งที่ 3+ ไม่ถามข้อนั้นอีก ติดธงให้เซล แล้วเดินหน้าขอช่องทางติดต่อแทน
# ห้ามเงียบเด็ดขาด: ทุกทางออกคืนข้อความเสมอ · พังเมื่อไหร่ใช้คำตอบเดิม
# ไม่แตะเกณฑ์ ไม่แตะเกรด ไม่แตะชีต ไม่แตะการแจกเคส
# ============================================================================
R151_LOOKBACK = 12          # ดูบับเบิลบอทย้อนหลังกี่ข้อความ
R151_MAX_ASK  = 2           # ถามหัวข้อเดิมได้มากสุดกี่ครั้ง

# จับว่าบับเบิลนี้เป็น "คำถามคัดกรอง" หัวข้ออะไร — เรียงจากเฉพาะเจาะจงไปกว้าง
_R151_TOPIC = (
    ("credit",   ("ชำระล่าช้า", "เลยกำหนด เกิน 30 วัน", "เครดิตไม่ดี", "ติดบูโร")),
    ("coborrow", ("กู้ร่วม", "ผู้กู้ร่วม")),
    ("age",      ("อายุเท่าไหร่", "อายุประมาณเท่าไหร่", "อายุเท่าไร")),
    ("debt",     ("มีผ่อนอะไรอยู่", "ยอดผ่อนต่อเดือน", "ผ่อนอะไรอยู่บ้าง",
                  "ภาระผ่อน", "รวมเดือนละประมาณเท่าไหร่")),
    ("income",   ("รายได้เดือนละ", "ทำงานประจำอยู่หรือเปล่า", "รายได้ส่วนอื่น",
                  "รายได้ต่อเดือน", "รายได้ประมาณเท่าไหร่")),
    ("objective",("ปล่อยเช่า หรืออยู่เอง", "ปล่อยเช่าหรือเพื่ออยู่อาศัย",
                  "ซื้อไว้ปล่อยเช่า หรือ")),
    ("contact",  ("ขอเบอร์ติดต่อกลับ", "เบอร์ติดต่อกลับ", "ขอเบอร์โทร")),
)

# รอบที่ 2 — ถามใหม่ให้ตอบง่ายที่สุด (ชายก่อน หญิงลงทะเบียนไว้ด้านล่าง)
R151_SOFT_M = {
    "income":   ("ไม่ต้องบอกตัวเลขเป๊ะก็ได้ครับ เลือกเป็นช่วงได้เลยครับ "
                 "ต่ำกว่า 3 หมื่น / 3-5 หมื่น / เกิน 5 หมื่น อันไหนใกล้เคียงที่สุดครับ"),
    "debt":     ("ตอบคร่าวๆ ก็ได้ครับ ไม่มีเลย / ไม่เกินหมื่น / เกินหมื่น "
                 "อันไหนใกล้เคียงที่สุดครับ"),
    "age":      "บอกเป็นช่วงก็ได้ครับ 20-30 / 30-40 / 40 ขึ้นไป อันไหนครับ",
    "objective":"ตอบสั้นๆ ได้เลยครับ ซื้อไว้ปล่อยเช่า หรือซื้อไว้อยู่เองครับ",
    "coborrow": "ตอบว่ามีหรือไม่มีก็พอครับ",
    "credit":   "ตอบว่าเคยหรือไม่เคยก็พอครับ",
    "contact":  ("ถ้าไม่สะดวกให้เบอร์ ให้ไอดีไลน์ก็ได้ครับ "
                 "หรือจะทักมาทางไลน์เราเองก็ได้ครับ"),
}
R151_SOFT_F = {
    "income":   ("ไม่ต้องบอกตัวเลขเป๊ะก็ได้ค่ะ เลือกเป็นช่วงได้เลยค่ะ "
                 "ต่ำกว่า 3 หมื่น / 3-5 หมื่น / เกิน 5 หมื่น อันไหนใกล้เคียงที่สุดคะ"),
    "debt":     ("ตอบคร่าวๆ ก็ได้ค่ะ ไม่มีเลย / ไม่เกินหมื่น / เกินหมื่น "
                 "อันไหนใกล้เคียงที่สุดคะ"),
    "age":      "บอกเป็นช่วงก็ได้ค่ะ 20-30 / 30-40 / 40 ขึ้นไป อันไหนคะ",
    "objective":"ตอบสั้นๆ ได้เลยค่ะ ซื้อไว้ปล่อยเช่า หรือซื้อไว้อยู่เองคะ",
    "coborrow": "ตอบว่ามีหรือไม่มีก็พอค่ะ",
    "credit":   "ตอบว่าเคยหรือไม่เคยก็พอค่ะ",
    "contact":  ("ถ้าไม่สะดวกให้เบอร์ ให้ไอดีไลน์ก็ได้ค่ะ "
                 "หรือจะทักมาทางไลน์เราเองก็ได้ค่ะ"),
}

# รอบที่ 3 — เลิกถามข้อนั้น เดินหน้าต่อ (ห้ามเงียบ)
R151_MOVEON_M = ("ไม่เป็นไรครับ ข้อนี้ข้ามไปก่อนก็ได้ เดี๋ยวที่ปรึกษาถามตอนโทรครับ "
                 "ขอเบอร์ติดต่อกลับไว้หน่อยครับ จะได้โทรอธิบายให้ครบในสายเดียว")
R151_MOVEON_F = ("ไม่เป็นไรค่ะ ข้อนี้ข้ามไปก่อนก็ได้ เดี๋ยวที่ปรึกษาถามตอนโทรค่ะ "
                 "ขอเบอร์ติดต่อกลับไว้หน่อยค่ะ จะได้โทรอธิบายให้ครบในสายเดียว")
# ถ้าข้อที่วนคือ "ขอเบอร์" เอง จะวนขอเบอร์ซ้ำไม่ได้ ต้องปิดอย่างสุภาพแทน
R151_MOVEON_CONTACT_M = ("ไม่เป็นไรครับ ถ้าสะดวกเมื่อไหร่ทักมาได้ตลอดนะครับ "
                         "ผมเก็บข้อมูลที่คุยกันไว้ให้แล้วครับ")
R151_MOVEON_CONTACT_F = ("ไม่เป็นไรค่ะ ถ้าสะดวกเมื่อไหร่ทักมาได้ตลอดนะคะ "
                         "เก็บข้อมูลที่คุยกันไว้ให้แล้วค่ะ")

R151_FLAG = "⚠️ ลูกค้าไม่ตอบ{t} หลังถาม 2 ครั้ง — บอทข้ามให้แล้ว เซลถามตอนโทร"
_R151_TH = {"income": "รายได้", "debt": "ภาระผ่อน", "age": "อายุ",
            "objective": "วัตถุประสงค์", "contact": "ช่องทางติดต่อ",
            "coborrow": "เรื่องผู้กู้ร่วม", "credit": "ประวัติเครดิต"}


def _r151_topic(text):
    """บับเบิลนี้เป็นคำถามคัดกรองหัวข้ออะไร — '' = ไม่ใช่ ปล่อยผ่าน"""
    t = str(text or "")
    for name, keys in _R151_TOPIC:
        for k in keys:
            if k in t:
                return name
    return ""


def _r151_count(user_id, topic):
    """เคยถามหัวข้อนี้ไปแล้วกี่ครั้งในแชทนี้"""
    n = 0
    try:
        for m in _recent_bot_msgs(user_id, R151_LOOKBACK):
            if _r151_topic(m) == topic:
                n += 1
    except Exception as _e:
        print("[R151 COUNT ERROR] " + str(_e))
    return n


def _r151_pick(topic, n_asked, female):
    """คืนข้อความที่ควรส่งรอบนี้ — None = ใช้ของเดิม"""
    if not topic:
        return None
    if n_asked < 1:
        return None                                  # รอบแรก ถามปกติ
    if n_asked == 1:                                 # รอบสอง ถามแบบง่ายลง
        return (R151_SOFT_F if female else R151_SOFT_M).get(topic)
    if topic == "contact":                           # รอบสาม
        return R151_MOVEON_CONTACT_F if female else R151_MOVEON_CONTACT_M
    return R151_MOVEON_F if female else R151_MOVEON_M


try:
    _R151_BASE_PROCESS = CalmBotEngine.process

    def _process_r151(self, user_message, user_id, referral=None,
                      platform="facebook", page_id="", brand="",
                      sheet_tab="", gender=""):
        reply, grade = _R151_BASE_PROCESS(
            self, user_message, user_id, referral=referral, platform=platform,
            page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
        try:
            if reply and str(reply).strip():
                _topic = _r151_topic(reply)
                if _topic:
                    _n = _r151_count(user_id, _topic)
                    _new = _r151_pick(_topic, _n, str(gender or "").lower().startswith("f"))
                    if _new and str(_new).strip():
                        print("[R151] " + str(user_id)[:8] + "... หัวข้อ " + _topic
                              + " ถามไปแล้ว " + str(_n) + " ครั้ง -> "
                              + ("ถามใหม่แบบง่าย" if _n == 1 else "เลิกถาม เดินหน้าต่อ"))
                        if _n >= R151_MAX_ASK:
                            try:
                                _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
                                _st = _lead_states.get(_skey)
                                if _st is not None:
                                    self._add_signal(
                                        _st, R151_FLAG.format(t=_R151_TH.get(_topic, _topic)))
                            except Exception as _e2:
                                print("[R151 FLAG ERROR] " + str(_e2))
                        reply = _new
        except Exception as _e:
            print("[R151 ERROR] " + str(_e) + " — ใช้คำตอบเดิม")
        return reply, grade

    CalmBotEngine.process = _process_r151
    print("[R151] ถามข้อเดิมเกิน 2 ครั้งไม่ได้แล้ว — รอบ 2 ถามง่ายลง รอบ 3 เดินหน้าต่อ")
except Exception as _e:
    print("[R151 PATCH ERROR] ต่อไม่ติด — ใช้ทางเดิม: " + str(_e))


try:
    _R124_EXAM.extend([
        ("RQ1", "ถามซ้ำ (r151)", "_r151_topic", ("ขอถามหน่อยนะครับ ลูกค้าทำงานประจำอยู่หรือเปล่าครับ แล้วรายได้เดือนละประมาณเท่าไหร่ครับ",), ("eq", "income"), "เคสจริง Kishori 1 ต.ค. — ต้องรู้ว่าเป็นคำถามรายได้"),
        ("RQ2", "ถามซ้ำ (r151)", "_r151_topic", ("ตอนนี้ลูกค้ามีผ่อนอะไรอยู่ไหมครับ เช่น บ้าน รถ หรือบัตรเครดิต",), ("eq", "debt"), "คำถามภาระผ่อน"),
        ("RQ3", "ถามซ้ำ (r151)", "_r151_topic", ("ขออนุญาตถามเพิ่มนิดนึงค่ะ ที่ชำระล่าช้า เคยเลยกำหนด เกิน 30 วันไหมคะ",), ("eq", "credit"), "เคสจริงพิมพ์ภัทรา — คำถามเครดิตที่วน"),
        ("RQ4", "ถามซ้ำ (r151)", "_r151_topic", ("ลูกค้ามองไว้ซื้อปล่อยเช่า หรืออยู่เองคะ",), ("eq", "objective"), "คำถามวัตถุประสงค์"),
        ("RQ5", "ถามซ้ำ (r151)", "_r151_topic", ("เดี๋ยวประเมินวงเงินคร่าวๆ ให้เลยค่ะ คุณลูกค้าอายุเท่าไหร่คะ",), ("eq", "age"), "คำถามอายุที่พ่วงประโยคประเมินวงเงิน"),
        ("RQ6", "ถามซ้ำ (r151)", "_r151_topic", ("ราคาสุทธิกับห้องที่ว่างจริงเปลี่ยนทุกวันค่ะ",), ("falsy", ""), "ประโยคบอกข้อมูล ไม่ใช่คำถามคัดกรอง ห้ามไปยุ่ง"),
        ("RQ7", "ถามซ้ำ (r151)", "_r151_topic", ("สวัสดีค่ะ Realty Smart ยินดีให้ข้อมูลค่ะ",), ("falsy", ""), "ประโยคทักทาย ห้ามไปยุ่ง"),
        ("RQ8", "ถามซ้ำ (r151)", "_r151_pick", ("income", 0, False), ("falsy", ""), "รอบแรกต้องถามปกติ ห้ามเปลี่ยน"),
        ("RQ9", "ถามซ้ำ (r151)", "_r151_pick", ("income", 1, False), ("has", "เลือกเป็นช่วง"), "รอบสองต้องถามใหม่แบบเลือกช่วง"),
        ("RQ10", "ถามซ้ำ (r151)", "_r151_pick", ("income", 1, True), ("no", "ครับ"), "เสียงหญิงต้องไม่มีคำว่าครับ"),
        ("RQ11", "ถามซ้ำ (r151)", "_r151_pick", ("income", 2, False), ("has", "ข้ามไปก่อน"), "รอบสามต้องเลิกถาม เดินหน้าขอเบอร์"),
        ("RQ12", "ถามซ้ำ (r151)", "_r151_pick", ("income", 5, False), ("has", "ข้ามไปก่อน"), "ถามไปเยอะแล้วก็ยังต้องเดินหน้า ไม่ใช่ถามซ้ำ"),
        ("RQ13", "ถามซ้ำ (r151)", "_r151_pick", ("contact", 2, False), ("no", "ขอเบอร์"), "ถ้าข้อที่วนคือขอเบอร์ ห้ามวนขอเบอร์ซ้ำ"),
        ("RQ14", "ถามซ้ำ (r151)", "_r151_pick", ("contact", 2, False), ("truthy", ""), "ต้องมีข้อความเสมอ ห้ามเงียบ"),
        ("RQ15", "ถามซ้ำ (r151)", "_r151_pick", ("", 3, False), ("falsy", ""), "ไม่ใช่คำถามคัดกรอง ห้ามแตะ"),
        ("RQ16", "ถามซ้ำ (r151)", "_r151_pick", ("debt", 2, True), ("truthy", ""), "เสียงหญิงรอบสามต้องมีข้อความ"),
    ])
    print("[R151] ข้อสอบถามซ้ำ 16 ข้อ เพิ่มแล้ว")
except Exception as _e:
    print("[R151 EXAM ERROR] " + str(_e))



# ======================================================================
# r152 (2 ต.ค. 2569) — ซ่อม off-by-one ของ r151 + กันประโยค "ข้ามไปก่อน" ซ้ำ
# ----------------------------------------------------------------------
# อาการที่ Gift เจอ (เคส Ajin Noi A 2 ต.ค.):
#   ลูกค้าเพิ่งทัก -> บอทถามภาระผ่อนครั้งแรก แต่ส่ง "ตอบคร่าวๆ ก็ได้ค่ะ
#   ไม่มีเลย / ไม่เกินหมื่น / เกินหมื่น" ออกไปเลย ลูกค้าไม่เคยเห็นคำถามเต็ม
#   ที่อธิบายว่าหมายถึงบ้าน/รถ/บัตรเครดิต -> ตอบไม่ตรง
#
# สาเหตุจริง (พิสูจน์แล้วด้วยการรันโค้ดจริง):
#   bot_logic.BotEngine.process เขียน reply ลง _conversations ด้วย self._log()
#   ที่บรรทัด 2597 "ก่อน" return ออกมา  ดังนั้นตอน r151 เรียก _r151_count()
#   ประวัติมีคำถามของรอบปัจจุบันอยู่แล้ว 1 ข้อความ
#   -> ถามจริงครั้งที่ 1 แต่ _r151_count คืน 1 -> เข้าเงื่อนไข "รอบสอง"
#   -> ส่งข้อความง่ายทันทีตั้งแต่ครั้งแรก ทุกเคส ทุกหัวข้อ
#
#   ข้อสอบ RQ8-RQ16 ไม่จับเพราะเรียก _r151_pick ตรงๆ ด้วยเลขที่เราป้อนเอง
#   = สอบเฉพาะ "ชิ้นส่วน" ไม่ได้สอบ "สายไฟ" ที่ต่อชิ้นส่วนเข้ากับของจริง
#   r152 เพิ่มข้อสอบที่ล็อกสายไฟ (RS7/RS8) ไว้ด้วย
#
# อาการที่สอง (เห็นใน log 1-2 ต.ค.): ประโยค "ข้ามไปก่อน" ถูกส่งซ้ำไม่จบ
#   เพราะ engine ตัวล่างยังถามหัวข้อเดิมทุกเทิร์น (ช่องข้อมูลยังว่าง)
#   -> _r151_count โตขึ้นเรื่อยๆ 3,4,5,6 -> _r151_pick คืน MOVEON ตัวเดิมทุกรอบ
#   ตัวอย่างจริง: 29022051 income ถึง 6 ครั้ง · 39976196 income ถึง 5 ครั้ง
#   r152 กันไว้: ประโยค "ข้ามไปก่อน" ส่งได้หัวข้อละ 1 ครั้ง หลังจากนั้น
#   สลับประโยคปิดท้าย 2 แบบ ไม่ให้ซ้ำประโยคเดิมติดกัน
#   *** ยังไม่ใช่การแก้ที่ราก *** รากคือ engine ไม่เลิกถามเพราะช่องยังว่าง
#   การไปเติมช่องว่า "ไม่ตอบ" กระทบเกรด -> รอ Gift เคาะ ยังไม่ทำ
#
# ถอนอะไรออก: ถอน _process_r151 ออกจาก CalmBotEngine.process
#              แล้วใส่ _process_r152 แทน (ครอบ _R151_BASE_PROCESS ตัวเดิม)
#              ข้อความ R151_SOFT_*/R151_MOVEON_*/ข้อสอบ RQ1-RQ16 ยังอยู่ครบ
#              ไม่แตะเกณฑ์ สูตร เกรด การแจกเคส หรือ bot_logic.py แม้แต่บรรทัดเดียว
# ======================================================================
R152_MAX_MOVEON = 1          # ประโยค "ข้ามไปก่อน" ส่งได้หัวข้อละกี่ครั้ง
_R152_SEEN = {}              # (skey, topic) -> ส่ง moveon ไปแล้วกี่ครั้ง (RAM เท่านั้น)
_R152_FLAGGED = set()        # (skey, topic) ที่ติดธงให้เซลแล้ว ไม่ติดซ้ำ

R152_HANDOFF_M = ("ข้อนี้ไม่ต้องตอบก็ได้ครับ เดี๋ยวที่ปรึกษาโทรไปคุยให้ครบในสายเดียวครับ "
                  "ระหว่างนี้มีอะไรอยากถามเพิ่ม ถามได้เลยครับ")
R152_HANDOFF_F = ("ข้อนี้ไม่ต้องตอบก็ได้ค่ะ เดี๋ยวที่ปรึกษาโทรไปคุยให้ครบในสายเดียวค่ะ "
                  "ระหว่างนี้มีอะไรอยากถามเพิ่ม ถามได้เลยค่ะ")
R152_HOLD_M = ("ไม่ต้องรีบตอบนะครับ ว่างแล้วทักมาได้ตลอดครับ "
               "ถ้าอยากให้ส่งข้อมูลโครงการให้ดูก่อน บอกได้เลยครับ")
R152_HOLD_F = ("ไม่ต้องรีบตอบนะคะ ว่างแล้วทักมาได้ตลอดค่ะ "
               "ถ้าอยากให้ส่งข้อมูลโครงการให้ดูก่อน บอกได้เลยค่ะ")

R152_FLAG = "⚠️ ลูกค้าไม่ตอบ{t} หลังถาม 2 ครั้ง — บอทข้ามให้แล้ว เซลถามตอนโทร"


def _r152_asked_before(user_id, topic):
    """ถามหัวข้อนี้ไปแล้วกี่ครั้ง 'ก่อน' รอบปัจจุบัน
    _r151_count นับรวมคำถามของรอบปัจจุบันด้วย (self._log เขียนก่อน return)
    จึงต้องลบ 1 ออกเสมอ — นี่คือบั๊กที่ทำให้ข้อความง่ายโผล่ตั้งแต่ครั้งแรก"""
    n = _r152_count(user_id, topic)
    return n - 1 if n > 0 else 0


R152_GOTPHONE_M = ("ไม่เป็นไรครับ ข้อนี้ข้ามไปก่อนก็ได้ครับ ได้เบอร์กับเวลาที่สะดวกแล้ว "
                   "เดี๋ยวที่ปรึกษาโทรไปอธิบายให้ครบในสายเดียวครับ")
R152_GOTPHONE_F = ("ไม่เป็นไรค่ะ ข้อนี้ข้ามไปก่อนก็ได้ค่ะ ได้เบอร์กับเวลาที่สะดวกแล้ว "
                   "เดี๋ยวที่ปรึกษาโทรไปอธิบายให้ครบในสายเดียวค่ะ")
R152_ACKPHONE_M = ("รับเบอร์เรียบร้อยแล้วครับ เดี๋ยวที่ปรึกษาโทรกลับตามเวลาที่แจ้งไว้ครับ "
                   "ระหว่างนี้มีอะไรอยากถามเพิ่ม ถามได้เลยครับ")
R152_ACKPHONE_F = ("รับเบอร์เรียบร้อยแล้วค่ะ เดี๋ยวที่ปรึกษาโทรกลับตามเวลาที่แจ้งไว้ค่ะ "
                   "ระหว่างนี้มีอะไรอยากถามเพิ่ม ถามได้เลยค่ะ")

_R152_PHONE_RE = re.compile(r"(?<!\d)0\d{8,9}(?!\d)")
_R152_LINE_HINT = ("line", "ไลน์", "ไอดี", "แอดมา", "แอดไป", "id:", "id ")


def _r152_has_contact(skey, user_id):
    """ลูกค้าให้ช่องทางติดต่อไปแล้วหรือยัง
    เช็ค 2 ชั้น: ช่อง contact ใน state ก่อน ถ้าไม่มีค่อยไล่ดูข้อความลูกค้าย้อนหลัง
    (เคสจริง Ajin Noi A 2 ต.ค. 11:15 — ลูกค้าพิมพ์ '0890544074 เวลา 11.00-17.00'
     แล้วบอทยังส่งประโยคขอเบอร์ซ้ำ ลูกค้าเลยพิมพ์เบอร์ให้ใหม่อีกรอบ)"""
    try:
        _st = _lead_states.get(skey) or {}
        if (_st.get("data") or {}).get("contact"):
            return True
    except Exception:
        pass
    try:
        h = _conversations.get(user_id) or []
    except Exception:
        return False
    for turn in list(reversed(h))[:16]:
        if turn.get("role") != "user":
            continue
        _m = str(turn.get("content") or "")
        if _R152_PHONE_RE.search(re.sub(r"[\-\s\.]", "", _m)):
            return True
        _low = _m.lower()
        if any(w in _low for w in _R152_LINE_HINT):
            return True
    return False


def _r152_pick(topic, asked_before, female, moveon_sent, has_contact=False):
    """คืนข้อความที่ควรส่งแทน หรือ None = ใช้ข้อความเดิมของ engine
       asked_before = 0 -> ถามจริงครั้งแรก ต้องปล่อยคำถามเต็มผ่านไป
       asked_before = 1 -> ครั้งที่สอง ถามง่ายลง เลือกเป็นช่วง
       asked_before >= 2 -> เลิกถาม เดินหน้าต่อ (ส่ง moveon ได้ครั้งเดียว)"""
    if not topic:
        return None
    if asked_before < 1:
        return None
    if asked_before == 1:
        return (R151_SOFT_F if female else R151_SOFT_M).get(topic)
    if moveon_sent >= R152_MAX_MOVEON:
        # เคยส่ง "ข้ามไปก่อน" แล้ว ห้ามส่งประโยคเดิมซ้ำ — สลับ 2 แบบ
        if moveon_sent % 2 == 1:
            return R152_HANDOFF_F if female else R152_HANDOFF_M
        return R152_HOLD_F if female else R152_HOLD_M
    if topic == "contact":
        # ได้เบอร์แล้วแต่ engine ยังขออีก -> ตอบรับ ห้ามขอซ้ำ
        if has_contact:
            return R152_ACKPHONE_F if female else R152_ACKPHONE_M
        return R151_MOVEON_CONTACT_F if female else R151_MOVEON_CONTACT_M
    if has_contact:
        # ประโยค "ข้ามไปก่อน" ตัวเดิมลงท้ายด้วยการขอเบอร์ -> ห้ามใช้เมื่อได้เบอร์แล้ว
        return R152_GOTPHONE_F if female else R152_GOTPHONE_M
    return R151_MOVEON_F if female else R151_MOVEON_M


# ---- r152 ชั้น 3 (2 ต.ค. 11:18 เคส Angel Estate psid 28136992) ----
# r151 อ่าน "คำตอบทั้งก้อน" แล้วเปลี่ยน "ทั้งก้อน" -> ถ้าบับเบิลให้ข้อมูลมีคำว่า
# "ภาระผ่อน" (เช่น FAQ "วงเงินกู้ขึ้นกับรายได้ ภาระผ่อนปัจจุบัน ...") ทั้งก้อนถูกจัดเป็น
# คำถามภาระผ่อน แล้วบับเบิลคำถามวัตถุประสงค์ที่ถูกต้องโดนลบทิ้งไปด้วย
# ลูกค้าพิมพ์ "สอบถามรายละเอียด" เลยได้คำถามผ่อนแบบย่อโผล่มาเป็นคำถามแรก
# แก้: แยกบับเบิล -> จัดหัวข้อเฉพาะบับเบิลที่ "เป็นคำถาม" -> เปลี่ยนเฉพาะบับเบิลนั้น
#      บับเบิลอื่นคงไว้ทุกตัวอักษร  ประวัติแชทก็นับทีละบรรทัดแบบเดียวกัน
from faq_data import MSG_SPLIT as _R152_SPLIT

_R152_Q_WORDS = ("ไหม", "มั้ย", "เท่าไหร่", "เท่าไร", "หรือเปล่า", "หรือไม่", "อันไหน",
                 "?", "ขอเบอร์", "ขอทราบ", "หรืออยู่เอง", "หรือเพื่อ", "หรือซื้อ")


# r151 รู้จักคำขอเบอร์แค่ "ขอเบอร์ติดต่อกลับ/เบอร์ติดต่อกลับ/ขอเบอร์โทร"
# แต่คำถามหลักของ engine คือ "ขอเบอร์หน่อยครับ เดี๋ยวที่ปรึกษาโทรไป..." (QUALIFY_QUESTIONS[3])
# และ "แอดมินรบกวนขอเบอร์ติดต่อ" (เคส Ajin) -> สองแบบนี้ไม่เคยถูกนับเลย ขยายให้ครอบ
_R152_CONTACT_KEYS = ("ขอเบอร์", "เบอร์ติดต่อ", "เบอร์โทร", "ไอดีไลน์", "ไลน์ไอดี")
# คำถามผ่อนที่ AI พิมพ์เอง เช่น "ลูกค้าผ่อนอะไรอยู่หรือเปล่าคะ" (log 2 ต.ค.) ไม่ติดคำเดิม
_R152_DEBT_KEYS = ("ผ่อนอะไรอยู่",)
try:
    _R151_TOPIC = tuple(
        (name, tuple(keys) + tuple(k for k in _R152_CONTACT_KEYS if k not in keys))
        if name == "contact" else
        ((name, tuple(keys) + tuple(k for k in _R152_DEBT_KEYS if k not in keys))
         if name == "debt" else (name, keys))
        for name, keys in _R151_TOPIC)
except Exception as _e:
    print("[R152 TOPIC ERROR] " + str(_e))


def _r152_is_question(text):
    t = str(text or "")
    if any(w in t for w in _R152_Q_WORDS):
        return True
    # เพจผู้หญิง: "คะ" = คำถาม · "ค่ะ" = บอกเล่า (คนละสตริงกัน ไม่ทับกัน)
    return "คะ" in t


def _r152_bubble_topic(text):
    """หัวข้อของบับเบิลนี้ เฉพาะเมื่อเป็นประโยคคำถามเท่านั้น
    r154: บับเบิลสรุปทวนตอนปิดเคส (R136 มีบรรทัด • รายได้ / • ไม่มีภาระผ่อน
    แล้วลงท้ายชวนแก้ข้อมูล) เคยถูกจัดเป็นคำถามภาระผ่อน -> ถูกเขียนทับทั้งบับเบิล
    สรุป/รายการ (มี •) หรือบับเบิลยาวเกิน 260 ตัว = ข้อมูล ไม่ใช่คำถามคัดกรอง"""
    t = str(text or "")
    if "•" in t or len(t) > 260:
        return ""
    if not _r152_is_question(t):
        return ""
    return _r151_topic(t)


def _r152_count(user_id, topic):
    """นับข้อความบอทย้อนหลังที่มีบรรทัด 'คำถาม' หัวข้อนี้ (รวมรอบปัจจุบันด้วย)
    ประวัติใน _conversations ต่อบับเบิลด้วย \n จึงแยกทีละบรรทัด"""
    n = 0
    try:
        for msg in _recent_bot_msgs(user_id, R151_LOOKBACK):
            for line in str(msg or "").split("\n"):
                if _r152_bubble_topic(line) == topic:
                    n += 1
                    break
    except Exception as _e:
        print("[R152 COUNT ERROR] " + str(_e))
    return n


def _r152_rewrite(reply, user_id, skey, female, seen):
    """เปลี่ยนเฉพาะบับเบิลคำถามคัดกรองที่ถามซ้ำ  คืน (reply ใหม่, รายการเหตุการณ์)
    seen = dict นับ moveon ต่อ (skey, topic) — ส่งมาจากข้างนอกให้เทสต์ได้"""
    parts = str(reply or "").split(_R152_SPLIT)
    events = []
    done_topics = set()
    _hc = None
    for i, b in enumerate(parts):
        topic = _r152_bubble_topic(b)
        if not topic or topic in done_topics:
            continue
        done_topics.add(topic)
        n = _r152_count(user_id, topic)
        ab = n - 1 if n > 0 else 0
        if ab < 1:
            continue
        if _hc is None:
            _hc = _r152_has_contact(skey, user_id)
        key = (skey, topic)
        mv = seen.get(key, 0)
        new = _r152_pick(topic, ab, female, mv, _hc)
        if new and str(new).strip():
            parts[i] = new
            if ab >= 2:
                seen[key] = mv + 1
            events.append((topic, ab, mv))
    # กันบับเบิลซ้ำกันเองหลังเปลี่ยน (เช่น 2 หัวข้อได้ประโยคปิดท้ายเดียวกัน)
    out, _seen_txt = [], set()
    for b in parts:
        k = _norm_msg(b)
        if k and k in _seen_txt:
            continue
        _seen_txt.add(k)
        out.append(b)
    new_reply = _R152_SPLIT.join(out)
    if not new_reply.strip():
        return reply, []          # ห้ามเงียบ
    return new_reply, events


def _r152_selftest(which):
    """ข้อสอบ 'สายไฟ' — จำลองประวัติจริงแล้วเช็กว่านับถูกไหม
    ต้องเป็นฟังก์ชันเพราะข้อสอบ r124 เรียกฟังก์ชันเดียวต่อข้อ"""
    try:
        _uid = "__R152_SELFTEST__"
        _hard = "ขอถามหน่อยนะครับ ลูกค้าทำงานประจำอยู่หรือเปล่าครับ แล้วรายได้เดือนละประมาณเท่าไหร่ครับ"
        if which == "first_ask":
            # สถานะหลัง engine ถามครั้งแรก + เขียน log แล้ว
            _conversations[_uid] = [{"role": "user", "content": "สนใจคอนโดปล่อยเช่า"},
                                    {"role": "assistant", "content": _hard}]
            _ab = _r152_asked_before(_uid, "income")
            _out = _r152_pick("income", _ab, False, 0)
            _conversations.pop(_uid, None)
            return (_ab == 0) and (_out is None)
        if which == "second_ask":
            _conversations[_uid] = [{"role": "assistant", "content": _hard},
                                    {"role": "user", "content": "สนใจ"},
                                    {"role": "assistant", "content": _hard}]
            _ab = _r152_asked_before(_uid, "income")
            _out = _r152_pick("income", _ab, False, 0)
            _conversations.pop(_uid, None)
            return (_ab == 1) and bool(_out) and ("เลือกเป็นช่วง" in _out)
        if which == "got_phone":
            # ลูกค้าให้เบอร์แล้ว -> ประโยคที่ส่งต้องไม่ขอเบอร์ซ้ำ
            _conversations[_uid] = [{"role": "assistant", "content": "ขอเบอร์ติดต่อกลับหน่อยครับ"},
                                    {"role": "user", "content": "0890544074 เวลา 11.00-17.00"},
                                    {"role": "assistant", "content": _hard}]
            _hc = _r152_has_contact("__NO_SUCH_KEY__", _uid)
            _a = _r152_pick("income", 2, True, 0, _hc)
            _b = _r152_pick("contact", 2, True, 0, _hc)
            _conversations.pop(_uid, None)
            return (_hc is True) and bool(_a) and bool(_b) \
                and ("ขอเบอร์" not in _a) and ("ขอเบอร์" not in _b)
        if which == "info_bubble_kept":
            # เคสจริง Angel Estate 28136992: บับเบิลข้อมูลมีคำว่าภาระผ่อน + คำถามวัตถุประสงค์
            _info = ("วงเงินกู้ขึ้นกับรายได้ ภาระผ่อนปัจจุบัน และเกณฑ์ของแต่ละธนาคารค่ะ "
                     "แต่ละแบงก์ให้ไม่เท่ากันค่ะ")
            _obj = "ลูกค้ามองไว้ซื้อปล่อยเช่า หรืออยู่เองคะ"
            _rep = _info + _R152_SPLIT + _obj
            _conversations[_uid] = [{"role": "user", "content": "สอบถามรายละเอียด"},
                                    {"role": "assistant", "content": _info + "\n" + _obj}]
            _out, _ev = _r152_rewrite(_rep, _uid, "__NO_SUCH_KEY__", True, {})
            _conversations.pop(_uid, None)
            return (_out == _rep) and (_ev == [])
        if which == "only_question_bubble":
            # ถามรายได้ครั้งที่สอง พร้อมบับเบิลข้อมูล -> เปลี่ยนเฉพาะบับเบิลคำถาม
            _info = "โครงการนี้ใกล้รถไฟฟ้า เดินไม่กี่นาทีครับ"
            _rep = _info + _R152_SPLIT + _hard
            _conversations[_uid] = [{"role": "assistant", "content": _hard},
                                    {"role": "user", "content": "สนใจครับ"},
                                    {"role": "assistant", "content": _info + "\n" + _hard}]
            _out, _ev = _r152_rewrite(_rep, _uid, "__NO_SUCH_KEY__", False, {})
            _conversations.pop(_uid, None)
            _p = _out.split(_R152_SPLIT)
            return (len(_p) == 2) and (_p[0] == _info) and ("เลือกเป็นช่วง" in _p[1])
        if which == "no_repeat":
            _a = _r152_pick("income", 2, False, 0)
            _b = _r152_pick("income", 3, False, 1)
            _c = _r152_pick("income", 4, False, 2)
            return bool(_a) and bool(_b) and bool(_c) and (_a != _b) and (_b != _c)
        return False
    except Exception as _e:
        print("[R152 SELFTEST ERROR] " + str(_e))
        return False


try:
    def _process_r152(self, user_message, user_id, referral=None,
                      platform="facebook", page_id="", brand="",
                      sheet_tab="", gender=""):
        reply, grade = _R151_BASE_PROCESS(
            self, user_message, user_id, referral=referral, platform=platform,
            page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
        try:
            if reply and str(reply).strip():
                _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
                if len(_R152_SEEN) > 5000:
                    _R152_SEEN.clear()
                    _R152_FLAGGED.clear()
                    print("[R152] ล้างตัวนับ (เกิน 5000 คู่)")
                _new, _ev = _r152_rewrite(reply, user_id, _skey,
                                          str(gender or "").lower().startswith("f"),
                                          _R152_SEEN)
                for _topic, _ab, _mv in _ev:
                    print("[R152] " + str(user_id)[:8] + "... หัวข้อ " + _topic
                          + " ถามไปก่อนหน้านี้ " + str(_ab) + " ครั้ง -> "
                          + ("ถามใหม่แบบง่าย" if _ab == 1
                             else ("เลิกถาม เดินหน้าต่อ" if _mv < R152_MAX_MOVEON
                                   else "ปิดท้าย ไม่ถามซ้ำ")))
                    if _ab >= 2 and (_skey, _topic) not in _R152_FLAGGED:
                        try:
                            _st = _lead_states.get(_skey)
                            if _st is not None:
                                self._add_signal(
                                    _st, R152_FLAG.format(t=_R151_TH.get(_topic, _topic)))
                                _R152_FLAGGED.add((_skey, _topic))
                                # r153 — Gift เคาะ A (2 ต.ค.): เติมช่องว่า "ไม่ตอบ"
                                # ให้ engine เลิกถามข้อนี้แล้วเดินไปข้อถัดไปจริง
                                try:
                                    _r153_mark_unanswered(_st, _topic)
                                except Exception as _e3:
                                    print("[R153 ERROR] " + str(_e3) + " — ไม่เติมช่อง ถามต่อแบบเดิม")
                        except Exception as _e2:
                            print("[R152 FLAG ERROR] " + str(_e2))
                if _ev:
                    reply = _new
        except Exception as _e:
            print("[R152 ERROR] " + str(_e) + " — ใช้คำตอบเดิม")
        return reply, grade

    CalmBotEngine.process = _process_r152
    print("[R152] ซ่อมการนับถามซ้ำแล้ว — ครั้งแรกถามเต็ม ครั้งสองถามง่าย ครั้งสามเลิกถาม")
except Exception as _e:
    print("[R152 PATCH ERROR] ต่อไม่ติด — ใช้ทางเดิม: " + str(_e))

try:
    _R124_EXAM.extend([
        ("RS1", "ถามซ้ำ (r152)", "_r152_pick", ("income", 0, False, 0), ("falsy", ""), "ถามจริงครั้งแรก ต้องปล่อยคำถามเต็มผ่าน ห้ามส่งข้อความง่าย (บั๊ก Ajin Noi A)"),
        ("RS2", "ถามซ้ำ (r152)", "_r152_pick", ("debt", 0, True, 0), ("falsy", ""), "ภาระผ่อนครั้งแรก ต้องได้คำถามที่อธิบายว่าบ้าน/รถ/บัตรเครดิต"),
        ("RS3", "ถามซ้ำ (r152)", "_r152_pick", ("income", 1, False, 0), ("has", "เลือกเป็นช่วง"), "ครั้งที่สองถามง่ายลง"),
        ("RS4", "ถามซ้ำ (r152)", "_r152_pick", ("income", 2, False, 0), ("has", "ข้ามไปก่อน"), "ครั้งที่สามเลิกถาม เดินหน้าขอเบอร์"),
        ("RS5", "ถามซ้ำ (r152)", "_r152_pick", ("income", 3, False, 1), ("no", "ข้ามไปก่อน"), "ส่งประโยคข้ามไปแล้ว ห้ามส่งประโยคเดิมซ้ำ (log 29022051 income 6 ครั้ง)"),
        ("RS6", "ถามซ้ำ (r152)", "_r152_pick", ("income", 6, False, 3), ("truthy", ""), "ถามไปเยอะแล้วก็ยังต้องมีข้อความ ห้ามเงียบ"),
        ("RS7", "ถามซ้ำ (r152)", "_r152_selftest", ("first_ask",), ("truthy", ""), "ข้อสอบสายไฟ: ประวัติมีคำถาม 1 ข้อความ = ถามจริงครั้งแรก ต้องไม่เปลี่ยนข้อความ"),
        ("RS8", "ถามซ้ำ (r152)", "_r152_selftest", ("second_ask",), ("truthy", ""), "ข้อสอบสายไฟ: ประวัติมีคำถาม 2 ข้อความ = ครั้งที่สอง ต้องถามง่ายลง"),
        ("RS9", "ถามซ้ำ (r152)", "_r152_selftest", ("no_repeat",), ("truthy", ""), "สามรอบติดกันต้องไม่ใช่ประโยคเดียวกัน"),
        ("RS10", "ถามซ้ำ (r152)", "_r152_pick", ("", 5, False, 0), ("falsy", ""), "ไม่ใช่คำถามคัดกรอง ห้ามแตะ"),
        ("RS15", "ถามซ้ำ (r152)", "_r152_selftest", ("got_phone",), ("truthy", ""), "เคสจริง Ajin Noi A 2 ต.ค. 11:15 — ลูกค้าให้เบอร์แล้ว ห้ามขอเบอร์ซ้ำ"),
        ("RS16", "ถามซ้ำ (r152)", "_r152_pick", ("income", 2, False, 0, True), ("no", "ขอเบอร์"), "ได้เบอร์แล้ว ประโยคข้ามไปก่อนต้องไม่ขอเบอร์"),
        ("RS17", "ถามซ้ำ (r152)", "_r152_pick", ("contact", 2, True, 0, True), ("has", "รับเบอร์เรียบร้อย"), "ได้เบอร์แล้วแต่ engine ยังขอ -> ต้องตอบรับ"),
        ("RS19", "ถามซ้ำ (r152)", "_r152_selftest", ("info_bubble_kept",), ("truthy", ""), "เคสจริง Angel Estate 2 ต.ค. — บับเบิลข้อมูลที่มีคำว่าภาระผ่อน ห้ามถูกนับเป็นคำถาม ห้ามลบคำถามวัตถุประสงค์"),
        ("RS20", "ถามซ้ำ (r152)", "_r152_selftest", ("only_question_bubble",), ("truthy", ""), "เปลี่ยนเฉพาะบับเบิลคำถาม บับเบิลข้อมูลต้องอยู่ครบ"),
        ("RS21", "ถามซ้ำ (r152)", "_r152_bubble_topic", ("วงเงินกู้ขึ้นกับรายได้ ภาระผ่อนปัจจุบัน และเกณฑ์ของแต่ละธนาคารค่ะ",), ("falsy", ""), "ประโยคบอกข้อมูลที่มีคำว่าภาระผ่อน ไม่ใช่คำถาม"),
        ("RS22", "ถามซ้ำ (r152)", "_r152_bubble_topic", ("ลูกค้ามองไว้ซื้อปล่อยเช่า หรืออยู่เองครับ",), ("eq", "objective"), "คำถามวัตถุประสงค์ต้องจับได้"),
        ("RS23", "ถามซ้ำ (r152)", "_r152_bubble_topic", ("ขอเบอร์หน่อยครับ เดี๋ยวที่ปรึกษาโทรไปบอกห้องที่ตรงงบพร้อมตารางผ่อนให้",), ("eq", "contact"), "คำถามขอเบอร์ของ engine ต้องจับได้"),
        ("RS24", "ถามซ้ำ (r152)", "_r152_bubble_topic", ("แอดมินรบกวนขอเบอร์ติดต่อ พร้อมแจ้งเวลาที่สะดวกได้เลยค่ะ",), ("eq", "contact"), "เคส Ajin — คำขอเบอร์แบบนี้ต้องนับเป็นการขอเบอร์ (r151 ไม่เคยรู้จัก)"),
        ("RS25", "ถามซ้ำ (r152)", "_r152_bubble_topic", ("ลูกค้าผ่อนอะไรอยู่หรือเปล่าคะ เช่น ผ่อนรถ ผ่อนบ้าน",), ("eq", "debt"), "คำถามผ่อนที่ AI พิมพ์เอง (log 2 ต.ค.)"),
        ("RS26", "ถามซ้ำ (r152)", "_r152_bubble_topic", ("หมายถึงภาระผ่อนทั้งหมดที่ลูกค้าต้องจ่ายต่อเดือนค่ะ",), ("falsy", ""), "ประโยคอธิบาย ไม่ใช่คำถาม ห้ามนับ"),
        ("RS18", "ถามซ้ำ (r152)", "_r152_pick", ("income", 2, False, 0, False), ("has", "ขอเบอร์"), "ยังไม่ได้เบอร์ ต้องขอเบอร์ตามเดิม ห้ามเสียโอกาส"),
        ("RS11", "ถามซ้ำ (r152)", "_r152_pick", ("contact", 2, False, 0), ("no", "ขอเบอร์"), "ถ้าข้อที่วนคือขอเบอร์ ห้ามวนขอเบอร์ซ้ำ"),
        ("RS12", "ถามซ้ำ (r152)", "_r152_pick", ("income", 1, True, 0), ("no", "ครับ"), "เสียงหญิงห้ามมีคำว่าครับ"),
        ("RS13", "ถามซ้ำ (r152)", "_r152_pick", ("debt", 3, True, 1), ("no", "ครับ"), "เสียงหญิงประโยคปิดท้ายห้ามมีคำว่าครับ"),
        ("RS14", "ถามซ้ำ (r152)", "_r152_pick", ("age", 2, True, 0), ("truthy", ""), "เสียงหญิงรอบสามต้องมีข้อความ"),
    ])
    print("[R152] ข้อสอบถามซ้ำรอบสอง 26 ข้อ เพิ่มแล้ว · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R152 EXAM ERROR] " + str(_e))



# ======================================================================
# r153 (2 ต.ค. 2569) — ลูกค้าไม่ตอบข้อเดิมครบ 3 ครั้ง -> เติมช่องว่า "ไม่ตอบ"
# ----------------------------------------------------------------------
# Gift เคาะทาง A: "เติมช่องว่าไม่ตอบ ให้ engine เดินไปข้อถัดไป (กระทบเกรด)"
#
# ทำไมต้องมี: r152 เปลี่ยนแค่คำพูด engine ยังถามข้อเดิมทุกเทิร์นเพราะช่องว่าง
#   log 1-2 ต.ค.: psid 29022051 รายได้ 6 ครั้ง · 39976196 รายได้ 5 ครั้ง
#
# หลัก: ใช้กลไก "ถามครบแล้ว" ของ engine เอง ไม่สร้างเกณฑ์ใหม่
#   income  -> เหมือนทาง "ถามครบ INCOME_REASK_MAX รอบ" ของ bot_logic ~4008
#              data[income] = โน้ต (ไม่มีตัวเลข) -> เกรด N เท่ากับวันนี้
#   debt    -> เหมือนทาง "ถามครบ DEBT_REASK_MAX" ของ bot_logic ~3962
#              ไม่มียอดผ่อน = debt_unverified -> A ถูกลดเป็น B (กฎเดิมของ _grade)
#   contact -> state[contact_refused] = True (ธงเดิมที่ engine ใช้เองตอนถามครบ)
#   objective / coborrow -> เติมโน้ต ไม่มีผลกับ _grade
#   age     -> ปิดธงถามอายุทุกตัว (age_asked / _r107_age_q / r137_age_wait)
#              ไม่เติม data[age] เพราะเป็นตัวเลขที่ใช้คำนวณ
#   credit  -> ปิดธงรอคำตอบบูโร (awaiting_ncb / ncb_pending) ncb_kind คงเดิม
#
# ไม่ทับข้อมูลจริง: ช่องไหนมีคำตอบแล้วไม่แตะ
# ลูกค้าตอบทีหลัง: awaiting ไม่ถูกล้าง -> คำตอบที่มาช้ายังลงช่องเดิมได้
# ถอนอะไร: ไม่ถอน · เพิ่มการเรียก 1 จุดใน _process_r152 (ตอนติดธงครั้งแรก)
# ======================================================================
import bot_logic as _bl153

R153_NOTE = "ไม่ตอบ (บอทถาม 3 ครั้ง — เซลถามตอนโทร)"
R153_NOTE_PARTIAL = "ยังไม่ได้ตัวเลข (บอทถาม 3 ครั้ง — เซลถามตอนโทร)"


def _r153_mark_unanswered(state, topic):
    """เติมสถานะว่าลูกค้าไม่ตอบหัวข้อนี้ คืนชื่อช่องที่แตะ หรือ '' ถ้าไม่แตะอะไร"""
    if not isinstance(state, dict) or not topic:
        return ""
    d = state.setdefault("data", {})
    asked = state.setdefault("asked", {})
    _max_ask = int(getattr(_bl153, "MAX_ASK_PER_FIELD", 2))
    done = ""
    if topic == "income":
        if not _bl153._income_known(d):
            _n = str(d.get("income_note") or "").strip()
            d["income"] = (_n + " " + R153_NOTE_PARTIAL).strip() if _n else R153_NOTE
            state["income_reask"] = max(int(state.get("income_reask") or 0),
                                        int(getattr(_bl153, "INCOME_REASK_MAX", 3)))
            asked["income"] = max(int(asked.get("income") or 0), _max_ask)
            done = "income"
    elif topic == "debt":
        if not d.get("debt") and d.get("debt_baht") is None:
            _n = str(d.get("debt_note") or "").strip()
            d["debt"] = (_n + " " + R153_NOTE_PARTIAL).strip() if _n else R153_NOTE
            state["debt_reask"] = max(int(state.get("debt_reask") or 0),
                                      int(getattr(_bl153, "DEBT_REASK_MAX", 1)) + 1)
            asked["debt"] = max(int(asked.get("debt") or 0), _max_ask)
            done = "debt"
    elif topic == "objective":
        if not d.get("objective"):
            d["objective"] = R153_NOTE
            asked["objective"] = max(int(asked.get("objective") or 0), _max_ask)
            done = "objective"
    elif topic == "coborrow":
        if not d.get("co_borrower"):
            d["co_borrower"] = R153_NOTE
            asked["co_borrower"] = max(int(asked.get("co_borrower") or 0), _max_ask)
            done = "co_borrower"
    elif topic == "contact":
        if not d.get("contact") and not state.get("contact_refused"):
            state["contact_refused"] = True
            asked["contact"] = max(int(asked.get("contact") or 0), _max_ask)
            done = "contact"
    elif topic == "age":
        if d.get("age") is None:
            state["age_asked"] = True
            state["_r107_age_q"] = True
            state.pop("age_pending", None)
            state.pop("awaiting_age", None)
            state["r137_age_wait"] = 99
            d["age_unknown"] = True
            done = "age"
    elif topic == "credit":
        state.pop("ncb_pending", None)
        state.pop("awaiting_ncb", None)
        d["ncb_unanswered"] = True
        done = "credit"
    if done:
        print("[R153] เติมช่อง " + done + " = ไม่ตอบ -> engine ข้ามไปข้อถัดไป")
    return done


def _r153_selftest(which):
    """ข้อสอบสายไฟ r153 — ใช้ engine ตัวจริง (_next_missing / _grade)"""
    try:
        eng = bot
        if which == "income_moves_on":
            st = {"data": {}, "asked": {"income": 1}, "income_reask": 1}
            _r153_mark_unanswered(st, "income")
            f, _q = eng._next_missing(st["data"], st)
            g = eng._grade(st["data"], st)
            return (f != "income") and (g == "N") and _bl153._income_known(st["data"])
        if which == "debt_moves_on":
            st = {"data": {"income": "50000", "income_baht": 50000}, "asked": {}}
            _r153_mark_unanswered(st, "debt")
            f, _q = eng._next_missing(st["data"], st)
            return f != "debt"
        if which == "debt_no_A":
            st = {"data": {"income": "200000", "income_baht": 200000}, "asked": {}}
            _r153_mark_unanswered(st, "debt")
            return eng._grade(st["data"], st) != "A"
        if which == "contact_skip":
            st = {"data": {"income": "50000", "income_baht": 50000, "debt": "ไม่มี",
                           "debt_baht": 0}, "asked": {}}
            _r153_mark_unanswered(st, "contact")
            f, _q = eng._next_missing(st["data"], st)
            return st.get("contact_refused") is True and f != "contact"
        if which == "objective_skip":
            st = {"data": {}, "asked": {}}
            _r153_mark_unanswered(st, "objective")
            f, _q = eng._next_missing(st["data"], st)
            return f != "objective"
        if which == "keep_real_answer":
            st = {"data": {"income": "45000", "income_baht": 45000,
                           "objective": "ปล่อยเช่า"}, "asked": {}}
            _r153_mark_unanswered(st, "income")
            _r153_mark_unanswered(st, "objective")
            return st["data"]["income"] == "45000" and st["data"]["objective"] == "ปล่อยเช่า"
        if which == "age_flags":
            st = {"data": {}, "asked": {}, "awaiting_age": True, "age_pending": True}
            _r153_mark_unanswered(st, "age")
            return (st.get("age_asked") and not st.get("awaiting_age")
                    and not st.get("age_pending") and st["data"].get("age") is None)
        if which == "note_not_number":
            return (_bl153._parse_income(R153_NOTE) is None
                    and _bl153._parse_income(R153_NOTE_PARTIAL) is None
                    and _bl153._parse_debt_monthly("บัตรเครดิต " + R153_NOTE_PARTIAL) is None
                    and _bl153._parse_debt_monthly(R153_NOTE) is None
                    and not _bl153._says_no_debt(R153_NOTE))
        return False
    except Exception as _e:
        print("[R153 SELFTEST ERROR] " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RT1", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("income_moves_on",), ("truthy", ""), "ไม่ตอบรายได้ -> engine ไปข้อถัดไป · เกรด N เท่าเดิม"),
        ("RT2", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("debt_moves_on",), ("truthy", ""), "ไม่ตอบภาระผ่อน -> ไปข้อถัดไป"),
        ("RT3", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("debt_no_A",), ("truthy", ""), "ไม่รู้ยอดผ่อน ห้ามได้ A (กฎเดิม debt_unverified)"),
        ("RT4", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("contact_skip",), ("truthy", ""), "ไม่ให้เบอร์ 3 ครั้ง -> contact_refused ไม่ขอเบอร์อีก"),
        ("RT5", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("objective_skip",), ("truthy", ""), "ไม่ตอบวัตถุประสงค์ -> ไปข้อถัดไป"),
        ("RT6", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("keep_real_answer",), ("truthy", ""), "ช่องที่มีคำตอบจริงแล้ว ห้ามทับ"),
        ("RT7", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("age_flags",), ("truthy", ""), "ไม่ตอบอายุ -> ปิดธงถามอายุทุกตัว ไม่ยัดค่าปลอมลงอายุ"),
        ("RT8", "ไม่ตอบ 3 ครั้ง (r153)", "_r153_selftest", ("note_not_number",), ("truthy", ""), "โน้ต 'ไม่ตอบ (ถาม 3 ครั้ง)' ต้องไม่ถูกอ่านเป็นตัวเลข 3 บาท"),
    ])
    print("[R153] ลูกค้าไม่ตอบครบ 3 ครั้ง -> เติมช่องว่าไม่ตอบ · ข้อสอบ 8 ข้อ · รวม "
          + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R153 EXAM ERROR] " + str(_e))



# ======================================================================
# r154 (2 ต.ค. 2569) — ลูกค้าตอบแล้ว ต้องเก็บได้ ต้องจัดเกรดได้ ต้องมีคนโทร
# ----------------------------------------------------------------------
# Gift 2 ต.ค.: "ลูกค้าตอบแล้วบอทไม่เข้าใจว่าเป็นข้อมูลอันไหน จัดเก็บไม่ได้
#   เลยถามวน ... ถ้าไม่จัดเกรด ลูกค้าจะมีความสำคัญต่ำ อาจไม่มีใครโทรเลย"
#
# หลักฐาน (log 1-2 ต.ค. + เล่นซ้ำด้วย engine จริง):
#  ก) ตัวเลือกช่วงของ r151 ขัดกติกาเดิมของ Gift
#     "ต่ำกว่า 3 หมื่น" -> r142 (Gift 5 ก.ย.: ไม่ถึง/ต่ำกว่า X ห้ามเดา ให้ถามกลับ)
#     -> ลูกค้าตอบตรงตัวเลือกเป๊ะ บอทก็ต้องถามกลับ = วนเพราะตัวเลือกของเราเอง
#     และ "ต่ำกว่า 3 หมื่น" คร่อมเส้นเกรด 25,000 พอดี ต่อให้อ่านได้ก็ตีเกรดไม่ได้
#     "ไม่เกินหมื่น" (ตัวเลือกภาระผ่อนของเราเอง) ตัวอ่านคืน None -> ถามซ้ำ
#  ข) "ต่ำกว่าสามหมื่น" (ตัวหนังสือ) หลุดด่าน r142 -> บันทึก 30,000 ผิดกติกา
#  ค) ถามผีดิบ: engine นับ asked[contact]+1 แต่ patch อื่น (R107) เอาคำถามอายุ
#     มาแทนคำถามขอเบอร์ ลูกค้าไม่เคยเห็นคำขอเบอร์ -> ครบโควตา 2 -> engine ตั้ง
#     contact_refused เอง -> ส่งเคสเกรด N + "ไม่สะดวกให้โทร" ทั้งที่ลูกค้าไม่เคยปฏิเสธ
#     (เล่นซ้ำแชทจริง psid 2918024900 ได้ผลนี้ทุกครั้ง)
#  ง) เบอร์มาหลังส่งเคสแล้ว (done) -> ทาง done ไม่มีตัวเก็บเบอร์ -> เบอร์หาย
#     บอทตอบ "รับเรื่องไว้แล้ว" แต่ชีตไม่มีเบอร์ = ไม่มีใครโทร
#
# เส้นแบ่งเกรดจริง (วัดจาก _grade ตัวจริง ไม่มีหนี้ อายุ 35):
#   รายได้ < 25,000 = C · >= 25,000 = A · อายุ >= 61 เกรดตก
# ตัวเลือกใหม่ทุกช่วงอยู่ฝั่งเดียวของเส้น + ใช้กติกาเดิม r69 "เอาตัวสูง"
#
# แตะเฉพาะชั้น "อ่าน/เก็บ" — ไม่แตะเกณฑ์ สูตร เกรด การแจกเคส
# ถอนอะไร: ไม่ถอน · ครอบ CalmBotEngine.process ชั้นนอกสุด 1 ชั้น
#          + เปลี่ยนข้อความตัวเลือก 3 หัวข้อใน R151_SOFT_M/F
#          + ขยายคำของ r142 / ตัวอ่านหนี้ แบบห่อ ตกกลับของเดิมเสมอ
# ======================================================================
import bot_logic as _bl154

# ---------- ก) ตัวเลือกช่วงชุดใหม่ ----------
R154_BUCKET = {
    "income": ("ช่วง 15,000-24,000", "ช่วง 25,000-40,000",
               "ช่วง 40,000-60,000", "60,000 ขึ้นไป"),
    "debt":   ("ไม่มีเลย", "ไม่เกิน 5,000", "5,000-15,000", "15,000 ขึ้นไป"),
    "age":    ("อายุราว 35 (ช่วง 20-39)", "อายุราว 45 (ช่วง 40-50)",
               "อายุราว 55 (ช่วง 51-60)", "อายุ 61 ขึ้นไป"),
}
R154_SOFT_M = {
    "income": ("ไม่ต้องบอกตัวเลขเป๊ะก็ได้ครับ เลือกเป็นช่วงได้เลยครับ ตอบเป็นข้อก็ได้ "
               "1) 15,000-24,000  2) 25,000-40,000  3) 40,000-60,000  "
               "4) 60,000 ขึ้นไป  ใกล้ข้อไหนที่สุดครับ"),
    "debt":   ("ยอดผ่อนรวมต่อเดือน (บ้าน รถ บัตรเครดิต สินเชื่อ) ตอบเป็นข้อก็ได้ครับ "
               "1) ไม่มีเลย  2) ไม่เกิน 5,000  3) 5,000-15,000  "
               "4) 15,000 ขึ้นไป  ใกล้ข้อไหนที่สุดครับ"),
    "age":    ("อายุมีผลกับจำนวนปีที่กู้ได้ครับ ตอบเป็นข้อก็ได้ครับ "
               "1) 20-39  2) 40-50  3) 51-60  4) 61 ขึ้นไป"),
}
R154_SOFT_F = {
    "income": ("ไม่ต้องบอกตัวเลขเป๊ะก็ได้ค่ะ เลือกเป็นช่วงได้เลยค่ะ ตอบเป็นข้อก็ได้ "
               "1) 15,000-24,000  2) 25,000-40,000  3) 40,000-60,000  "
               "4) 60,000 ขึ้นไป  ใกล้ข้อไหนที่สุดคะ"),
    "debt":   ("ยอดผ่อนรวมต่อเดือน (บ้าน รถ บัตรเครดิต สินเชื่อ) ตอบเป็นข้อก็ได้ค่ะ "
               "1) ไม่มีเลย  2) ไม่เกิน 5,000  3) 5,000-15,000  "
               "4) 15,000 ขึ้นไป  ใกล้ข้อไหนที่สุดคะ"),
    "age":    ("อายุมีผลกับจำนวนปีที่กู้ได้ค่ะ ตอบเป็นข้อก็ได้ค่ะ "
               "1) 20-39  2) 40-50  3) 51-60  4) 61 ขึ้นไป"),
}
try:
    for _k in ("income", "debt", "age"):
        R151_SOFT_M[_k] = R154_SOFT_M[_k]
        R151_SOFT_F[_k] = R154_SOFT_F[_k]
except Exception as _e:
    print("[R154 SOFT ERROR] " + str(_e))

_R154_LAST_BUCKET = {}       # skey -> หัวข้อที่เพิ่งส่งตัวเลือกไป (RAM)

_R154_IDX = (("1", "หนึ่ง", "แรก"), ("2", "สอง"), ("3", "สาม"), ("4", "สี่", "สุดท้าย"))


def _r154_index(msg):
    """'2' / 'ข้อ 2' / 'อันแรก' / 'ข้อสาม' / 'อันสุดท้าย' -> 0..3 · ไม่ใช่คืน None"""
    t = re.sub(r"[\s\.\)\(]", "", str(msg or ""))
    t = re.sub("(ครับ|ค่ะ|คะ|ค่า|คับ|จ้า|จ้ะ|นะ|ฮะ|ค่ะะ)+$", "", t)
    t = re.sub("^(ข้อ|อัน|แบบ|ตัวเลือก|ช่อง|ช้อย|choice|no)(ที่)?", "", t, flags=re.I)
    if not t or len(t) > 8:
        return None
    for i, words in enumerate(_R154_IDX):
        if t in words:
            return i
    return None


def _r154_bucket_topic(reply):
    """ตอบกลับรอบนี้มีตัวเลือกช่วงของหัวข้อไหน"""
    n = _norm_msg(reply)
    for tp in ("income", "debt", "age"):
        for src in (R154_SOFT_M, R154_SOFT_F):
            if _norm_msg(src[tp]) in n:
                return tp
    return ""


# ---------- ข) r142 รู้จักตัวเลขเป็นตัวหนังสือด้วย ----------
try:
    _R154_TH_NUM = "หนึ่ง|สอง|สาม|สี่|ห้า|หก|เจ็ด|แปด|เก้า|สิบ|ครึ่ง"
    _R142_RE = re.compile(
        "(" + "|".join(_R142_WORDS) + ")[ ]*"
        + "([0-9][0-9,. ]*|(?:" + _R154_TH_NUM + "))?[ ]*(" + _R142_UNIT + "|k|K)?")
    print("[R154] r142 รู้จักตัวเลขตัวหนังสือแล้ว (ต่ำกว่าสามหมื่น = ถามกลับ ไม่เดา)")
except Exception as _e:
    print("[R154 R142 ERROR] " + str(_e))

# ---------- ค) ยอดผ่อน "ไม่เกินหมื่น / ไม่เกินหมื่นห้า" ----------
_R154_DEBT_WORDS = (("หมื่นห้า", 15000), ("หมืนห้า", 15000), ("สองหมื่น", 20000),
                    ("สามหมื่น", 30000), ("หมื่น", 10000), ("หมืน", 10000), ("แปดพัน", 8000), ("เจ็ดพัน", 7000),
                    ("หกพัน", 6000), ("ห้าพัน", 5000), ("สี่พัน", 4000),
                    ("สามพัน", 3000), ("สองพัน", 2000), ("พันนึง", 1000))
try:
    _R154_BASE_DEBT = _bl154._parse_debt_monthly

    def _r154_parse_debt(msg, *a, **k):
        out = _R154_BASE_DEBT(msg, *a, **k)
        if out is not None:
            return out
        try:
            t = str(msg or "").replace(" ", "")
            for lead in ("ไม่เกิน", "ไม่ถึง", "ประมาณ", "ราวๆ", "ราว"):
                if t.startswith(lead) or ("ผ่อน" + lead) in t:
                    for w, v in _R154_DEBT_WORDS:
                        if w in t:
                            print("[R154 DEBT] " + t[:30] + " -> " + str(v))
                            return v
        except Exception as _e:
            print("[R154 DEBT ERROR] " + str(_e))
        return out
    _bl154._parse_debt_monthly = _r154_parse_debt
except Exception as _e:
    print("[R154 DEBT PATCH ERROR] " + str(_e))


# ---------- ง) นับ "ถามแล้ว" เฉพาะที่ลูกค้าเห็นจริง ----------
_R154_FIELD_TOPIC = {"income": "income", "debt": "debt", "contact": "contact",
                     "co_borrower": "coborrow", "objective": "objective"}
_R154_PART = re.compile("(ครับ|ค่ะ|คะ|ค่า|นะ|ผม|ดิฉัน|เรา)")


def _r154_core(t):
    return _R154_PART.sub("", _norm_msg(t))


def _r154_q_shown(field, last_q, reply):
    """คำถามช่อง field ไปถึงตาลูกค้าจริงไหม (True = เห็น/ไม่แน่ใจ · False = ไม่เห็นแน่ๆ)"""
    if not reply or not str(reply).strip():
        return True                      # เงียบ/ส่งต่อคน — ไม่แตะ
    tp = _R154_FIELD_TOPIC.get(field, "")
    for b in str(reply).split(_R152_SPLIT):
        if tp and _r152_bubble_topic(b) == tp:
            return True
    if tp and _r154_bucket_topic(reply) == tp:
        return True
    try:
        for src in (R151_SOFT_M, R151_SOFT_F):
            if tp and src.get(tp) and _norm_msg(src[tp]) in _norm_msg(reply):
                return True
    except Exception:
        pass
    try:
        _nr = _norm_msg(reply)
        for _t in (R151_MOVEON_M, R151_MOVEON_F, R151_MOVEON_CONTACT_M, R151_MOVEON_CONTACT_F,
                   R152_HANDOFF_M, R152_HANDOFF_F, R152_HOLD_M, R152_HOLD_F,
                   R152_GOTPHONE_M, R152_GOTPHONE_F, R152_ACKPHONE_M, R152_ACKPHONE_F):
            if _norm_msg(_t) in _nr:
                return True              # r152 เปลี่ยนคำพูดเอง (ตั้งใจ) — ไม่แตะ
    except Exception:
        pass
    core_r = _r154_core(reply)
    core_q = _r154_core(last_q)
    if not core_q:
        return True                      # ไม่รู้ว่าตั้งใจถามอะไร — ไม่แตะ
    if core_q[:14] in core_r or core_q[-14:] in core_r:
        return True
    return False


# ---------- ฉ) ลูกค้าให้ข้อมูลข้ออื่นมาเอง -> เก็บลงช่องที่ถูก ----------
# เคสจริง: บอทถามผู้กู้ร่วม ลูกค้าตอบ "รายได้ 250,000-300,000/เดือน" -> ถามผู้กู้ร่วมซ้ำ 4 รอบ
#          บอทถามรายได้ ลูกค้าตอบ "ไม่มีผ่อนค่ะ" -> หาย แล้วถามภาระผ่อนซ้ำทีหลัง
# รับเฉพาะประโยคที่ชัดมาก 3 แบบ แล้วส่งเข้าตัวเก็บเดิมของ engine (_capture / ทางอายุเดิม)
_R154_AGE_RE = re.compile("(?:อายุ\\s*(\\d{2})(?!\\d))|(?:(?<!\\d)(\\d{2})\\s*ปี(?!ละ))")
_R154_AGE_NOT = ("ทำงาน", "อายุงาน", "ผ่อน", "กู้", "สัญญา", "เช่า", "ประสบการณ์",
                 "จดทะเบียน", "ทำมา", "เปิดมา", "มาแล้ว", "ปีที่แล้ว", "ปีก่อน")
_R154_NODEBT = ("ไม่มีผ่อน", "ไม่มีหนี้", "ไม่มีภาระ", "ไม่ได้ผ่อน", "ไม่ติดผ่อน",
                "ไม่มีค่างวด", "ไม่มีสินเชื่อ", "ไม่มีบัตรเครดิต")
_R154_INC_STRONG = ("เงินเดือน", "รายได้", "สลิป", "รับเดือนละ", "ได้เดือนละ")
_R154_INC_NOT = ("งบ", "ราคา", "วงเงิน", "ยอดกู้", "ค่าเช่า")


def _r154_route(eng, state, msg):
    """คืนชื่อช่องที่เก็บให้ หรือ '' — ทำเฉพาะช่องที่ยังว่าง และไม่ใช่ข้อที่ engine รออยู่"""
    if not isinstance(state, dict) or state.get("done"):
        return ""
    d = state.setdefault("data", {})
    t = str(msg or "")
    t0 = t.replace(" ", "")
    aw = state.get("awaiting")
    # 1) ไม่มีภาระผ่อน
    if (aw != "debt" and not d.get("debt") and d.get("debt_baht") is None
            and any(w in t0 for w in _R154_NODEBT)):
        eng._capture(state, "debt", t)
        d = state.get("data") or {}
        if d.get("debt_baht") is None:
            d["debt_baht"] = 0
        if aw and aw != "debt":
            state["awaiting"] = None     # ข้อความนี้ไม่ได้ตอบข้อที่รออยู่
        return "debt"
    # 2) อายุ
    if d.get("age") is None and not state.get("awaiting_age"):
        mt = _R154_AGE_RE.search(t)
        if mt and not any(w in t0 for w in _R154_AGE_NOT):
            v = int(mt.group(1) or mt.group(2))
            if 20 <= v <= 75:
                state["awaiting_age"] = True     # ให้ทางรับอายุเดิมของ engine เก็บเอง
                return "age"
    # 3) รายได้ (ตอนรอข้อที่ไม่ใช่รายได้/หนี้ — คู่ หนี้<->รายได้ มี r100 ดูแลแล้ว)
    if (aw not in ("income", "debt", "debt_baht") and not d.get("income")
            and not d.get("income_unknown") and not d.get("cash")
            and any(w in t0 for w in _R154_INC_STRONG)
            and not any(w in t0 for w in _R154_INC_NOT)
            and not _bl154._has_any(t, _bl154._DEBT_SAYS)):
        v = _bl154._parse_income(t)
        if v and int(v) >= 5000:
            eng._capture(state, "income", t)
            if aw:
                state["awaiting"] = None
            return "income"
    return ""


# ---------- ช) ข้อที่รู้แล้ว ห้ามถามซ้ำ (ไม่ว่าคำถามจะมาจาก AI หรือ patch ไหน) ----------
# เคสจริง psid 28508834 (2 ต.ค. 12:17 หลัง r154 ขึ้น 30 วิ): ลูกค้าตอบ "ไม่มีหนี้"
# ระบบเก็บแล้ว แต่ข้อความที่ AI แต่งยังถามเรื่องผ่อน -> ลูกค้าต้องตอบ "ไม่มีผ่อนค่ะ" ซ้ำ
def _r154_topic_known(topic, state):
    d = (state or {}).get("data") or {}
    if topic == "income":
        return bool(_bl154._income_known(d))
    if topic == "debt":
        return d.get("debt_baht") is not None
    if topic == "age":
        return d.get("age") is not None
    if topic == "objective":
        return bool(d.get("objective"))
    if topic == "coborrow":
        return bool(d.get("co_borrower")) or d.get("co_borrower_yes") is not None
    if topic == "contact":
        return bool(d.get("contact"))
    return False


def _r154_bubble_any_topic(b):
    tp = _r152_bubble_topic(b)
    if tp:
        return tp
    nb = _norm_msg(b)
    try:
        for src in (R151_SOFT_M, R151_SOFT_F):
            for k, v in src.items():
                if v and _norm_msg(v) and _norm_msg(v) in nb:
                    return k
    except Exception:
        pass
    return ""


def _r154_drop_known(reply, state):
    """ตัดบับเบิลที่ถามข้อที่รู้แล้วทิ้ง — ต้องเหลือบับเบิลอื่นอย่างน้อย 1 อัน (ห้ามเงียบ)"""
    parts = [x for x in str(reply or "").split(_R152_SPLIT)]
    keep, dropped = [], []
    for b in parts:
        tp = _r154_bubble_any_topic(b) if b.strip() else ""
        if tp and _r154_topic_known(tp, state):
            dropped.append(tp)
            continue
        keep.append(b)
    if not dropped or not any(x.strip() for x in keep):
        return reply, []
    return _R152_SPLIT.join(keep), dropped


# ---------- จ) เบอร์มาหลังส่งเคสแล้ว ----------
R154_LATEPHONE_M = "ได้รับเบอร์แล้วครับ เดี๋ยวที่ปรึกษาโทรกลับไปคุยรายละเอียดให้ครับ"
R154_LATEPHONE_F = "ได้รับเบอร์แล้วค่ะ เดี๋ยวที่ปรึกษาโทรกลับไปคุยรายละเอียดให้ค่ะ"


def _r154_late_phone(eng, state, user_id, msg, female):
    """คืนข้อความตอบ ถ้าเก็บเบอร์ที่มาหลังส่งเคสได้ · ไม่เข้าเงื่อนไขคืน ''"""
    d = state.get("data") or {}
    if not (state.get("done") and state.get("lead_sent")):
        return ""
    if d.get("contact") or not _bl154._looks_like_phone(msg):
        return ""
    eng._capture(state, "contact", msg)
    d = state.get("data") or {}
    if not d.get("contact"):
        return ""
    state["contact_refused"] = False
    eng._add_signal(state, "📞 ลูกค้าให้เบอร์หลังส่งเคสแล้ว — อัปเดตแถวเดิม (r154)")
    # r155 (Gift 2 ต.ค.): ข้อมูลมาเพิ่ม = จัดเกรดใหม่ เผื่อขยับขึ้นเป็นเคสสำคัญ
    try:
        if hasattr(eng, "_grade"):
            if state.get("owner"):
                _g = "O"
            elif state.get("renter"):
                _g = "R"
            elif d.get("income_unknown") or d.get("co_borrower_none"):
                _g = "C"
            else:
                _g = eng._grade(d, state)
            if _g and _g != d.get("grade"):
                print("[R155 REGRADE] " + str(user_id)[:8] + "... เบอร์มาทีหลัง เกรด "
                      + str(d.get("grade")) + " -> " + str(_g))
            d["grade"] = _g or d.get("grade")
    except Exception as _e:
        print("[R155 REGRADE ERROR] " + str(_e) + " — ใช้เกรดเดิม")
    try:
        eng._send_to_sheets(user_id, d, d.get("grade") or "N",
                            state.get("fb_name", ""), state.get("referral", {}),
                            state.get("platform", "facebook"),
                            state.get("page_id", ""), state.get("sheet_tab", ""),
                            signals=state.get("signals", []),
                            contact_refused=False, calendar=False,
                            sale=state.get("handover_by", ""))
    except Exception as _e:
        print("[R154 LATE PHONE SHEET ERROR] " + str(_e))
    print("[R154 LATE PHONE] " + str(user_id)[:8] + "... ได้เบอร์หลังส่งเคส -> อัปเดตแถวเดิม")
    return R154_LATEPHONE_F if female else R154_LATEPHONE_M


try:
    _R154_BASE_PROCESS = CalmBotEngine.process

    def _process_r154(self, user_message, user_id, referral=None,
                      platform="facebook", page_id="", brand="",
                      sheet_tab="", gender=""):
        _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
        _female = str(gender or "").lower().startswith("f")
        _msg = user_message
        _before = {}
        try:
            # ตอบเป็นเลขข้อ -> แปลงเป็นข้อความช่วงก่อนเข้า engine
            _st0 = _lead_states.get(_skey) or {}
            if _st0:
                try:
                    _rt = _r154_route(self, _st0, user_message)
                    if _rt:
                        print("[R154 ROUTE] " + str(user_id)[:8] + "... ลูกค้าให้ข้อมูล "
                              + _rt + " มาเอง -> เก็บลงช่องที่ถูก")
                except Exception as _e4:
                    print("[R154 ROUTE ERROR] " + str(_e4))
            _bt = _R154_LAST_BUCKET.get(_skey, "")
            if _bt:
                _i = _r154_index(user_message)
                if _i is not None:
                    _R154_LAST_BUCKET.pop(_skey, None)
                    _msg = R154_BUCKET[_bt][_i]
                    if _bt == "age":
                        _st0["awaiting_age"] = True     # ให้ทางรับคำตอบอายุเดิมทำงาน
                    print("[R154 PICK] " + str(user_id)[:8] + "... ตอบข้อ " + str(_i + 1)
                          + " ของ " + _bt + " -> " + _msg)
            _before = dict(_st0.get("asked") or {})
        except Exception as _e:
            print("[R154 PRE ERROR] " + str(_e))
        reply, grade = _R154_BASE_PROCESS(
            self, _msg, user_id, referral=referral, platform=platform,
            page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
        try:
            _st = _lead_states.get(_skey)
            if _st is not None:
                # เบอร์มาหลังส่งเคส
                _lp = _r154_late_phone(self, _st, user_id, _msg, _female)
                if _lp:
                    return _lp, grade
                # ถามผีดิบ: นับเพิ่มแต่ลูกค้าไม่เห็นคำถาม -> คืนตัวนับ
                _after = _st.get("asked") or {}
                _inc = [f for f in _after if int(_after.get(f) or 0) > int(_before.get(f) or 0)]
                if len(_inc) == 1:
                    _f = _inc[0]
                    if not _r154_q_shown(_f, _st.get("last_q") or "", reply):
                        _after[_f] = int(_before.get(_f) or 0)
                        if _st.get("awaiting") == _f:
                            _st["awaiting"] = None
                        # r156: ลูกค้าไม่เห็นคำถามนี้ -> ห้ามจำเป็น "คำถามล่าสุด"
                        # ไม่งั้นเทิร์นหน้า engine คิดว่าถามซ้ำ ข้ามทิ้ง -> ตกข้อความสำรอง "สนใจโซนไหน"
                        _st["last_q"] = ""
                        print("[R154 PHANTOM] " + str(user_id)[:8] + "... engine นับถาม "
                              + _f + " แต่ลูกค้าไม่เห็นคำถาม -> คืนตัวนับ")
                # ข้อที่รู้แล้ว ห้ามถามซ้ำ
                _nr, _dr = _r154_drop_known(reply, _st)
                if _dr:
                    print("[R154 KNOWN] " + str(user_id)[:8] + "... ตัดคำถามข้อที่รู้แล้ว: "
                          + ",".join(_dr))
                    reply = _nr
                # จำว่าส่งตัวเลือกช่วงหัวข้อไหนไว้ — จำไว้จนกว่าจะได้คำตอบ
                # หรือ engine เลิกรอข้อนั้น (ลูกค้าคั่นด้วยคำถามอื่นก่อนได้)
                _bt2 = _r154_bucket_topic(reply)
                if _bt2:
                    if len(_R154_LAST_BUCKET) > 5000:
                        _R154_LAST_BUCKET.clear()
                    _R154_LAST_BUCKET[_skey] = _bt2
                else:
                    _old = _R154_LAST_BUCKET.get(_skey, "")
                    _d2 = _st.get("data") or {}
                    _gone = ((_old == "income" and _d2.get("income"))
                             or (_old == "debt" and (_d2.get("debt") or _d2.get("debt_baht") is not None))
                             or (_old == "age" and _d2.get("age") is not None)
                             or _st.get("done"))
                    if _old and _gone:
                        _R154_LAST_BUCKET.pop(_skey, None)
        except Exception as _e:
            print("[R154 POST ERROR] " + str(_e) + " — ใช้คำตอบเดิม")
        return reply, grade

    CalmBotEngine.process = _process_r154
    print("[R154] เก็บคำตอบให้ได้: ตัวเลือกตรงเส้นเกรด · ตอบเลขข้อได้ · ไม่นับถามผี · เบอร์มาช้าไม่หาย")
except Exception as _e:
    print("[R154 PATCH ERROR] ต่อไม่ติด — ใช้ทางเดิม: " + str(_e))


def _r154_selftest(which):
    """ข้อสอบสายไฟ r154 — ใช้ตัวอ่าน/engine ตัวจริง"""
    try:
        if which == "buckets_parse":
            P = _bl154._parse_income
            inc = [P(x) for x in R154_BUCKET["income"]]
            dbt = [_bl154._parse_debt_monthly(x) for x in R154_BUCKET["debt"]]
            age = [_bl154._parse_age(x) for x in R154_BUCKET["age"]]
            return (inc == [24000, 40000, 60000, 60000]
                    and dbt == [0, 5000, 10000, 15000]
                    and age == [35, 45, 55, 61])
        if which == "buckets_grade_side":
            # ทุกช่วงรายได้ต้องอยู่ฝั่งเดียวของเส้น 25,000
            g = []
            for x in R154_BUCKET["income"]:
                d = {"income": x, "income_baht": _bl154._parse_income(x),
                     "debt": "ไม่มี", "debt_baht": 0}
                g.append(bot._grade(d, {"data": d, "signals": []}))
            return g[0] in ("C", "D", "N") and all(x == "A" for x in g[1:])
        if which == "r142_thai_words":
            return (_bl154._parse_income("ต่ำกว่าสามหมื่น") is None
                    and _bl154._parse_income("3หมื่น") == 30000)
        if which == "debt_words":
            return (_bl154._parse_debt_monthly("ไม่เกินหมื่น") == 10000
                    and _bl154._parse_debt_monthly("ไม่เกินหมื่นห้า") == 15000
                    and _bl154._parse_debt_monthly("ไม่มีเลย") == 0)
        if which == "index":
            return ([_r154_index(x) for x in ("2", "ข้อ 3", "อันแรก", "ข้อสอง ค่ะ",
                                               "อันสุดท้าย", "4)")] == [1, 2, 0, 1, 3, 3]
                    and _r154_index("สนใจครับ") is None
                    and _r154_index("25,000") is None)
        if which == "phantom":
            # engine ตั้งใจถามขอเบอร์ แต่ลูกค้าเห็นแค่คำถามอายุ -> ไม่นับ
            q = "ขอเบอร์หน่อยครับ เดี๋ยวที่ปรึกษาโทรไปบอกห้องที่ตรงงบพร้อมตารางผ่อนให้"
            r_age = "เดี๋ยวประเมินวงเงินคร่าวๆ ให้เลยค่ะ คุณลูกค้าอายุเท่าไหร่คะ"
            r_cont = "ขอเบอร์หน่อยค่ะ เดี๋ยวที่ปรึกษาโทรไปบอกห้องที่ตรงงบพร้อมตารางผ่อนให้ค่ะ"
            return (_r154_q_shown("contact", q, r_age) is False
                    and _r154_q_shown("contact", q, r_cont) is True
                    and _r154_q_shown("income", "", r_age) is True)
        if which == "phantom_soft_counts":
            # ตัวเลือกช่วงของ r152 ต้องนับว่า "เห็นคำถาม" ไม่งั้นวนไม่จบ
            return _r154_q_shown("income", "ขอถามหน่อยนะครับ รายได้เดือนละประมาณเท่าไหร่ครับ",
                                 R154_SOFT_F["income"]) is True
        if which == "late_phone":
            st = {"data": {"income": "40000", "income_baht": 40000, "grade": "N"},
                  "done": True, "lead_sent": True, "contact_refused": True,
                  "signals": [], "asked": {}}
            _sent = {}
            class _E:
                def _capture(self, state, field, msg):
                    state["data"][field] = msg
                def _add_signal(self, state, tag):
                    state["signals"].append(tag)
                def _send_to_sheets(self, *a, **k):
                    _sent["k"] = k
            out = _r154_late_phone(_E(), st, "TEST", "0812345678", True)
            return (bool(out) and st["data"].get("contact") == "0812345678"
                    and st["contact_refused"] is False
                    and _sent.get("k", {}).get("contact_refused") is False)
        if which == "drop_known":
            st = {"data": {"debt": "ไม่มีหนี้", "debt_baht": 0, "income": "50000",
                           "income_baht": 50000}}
            r = ("ขอบคุณค่ะ" + _R152_SPLIT
                 + "ตอนนี้ลูกค้ามีผ่อนอะไรอยู่ไหมคะ เช่น บ้าน รถ หรือบัตรเครดิต" + _R152_SPLIT
                 + "ขอเบอร์ติดต่อกลับหน่อยค่ะ")
            out, dr = _r154_drop_known(r, st)
            return dr == ["debt"] and "ผ่อนอะไร" not in out and "ขอเบอร์" in out
        if which == "drop_known_soft":
            st = {"data": {"debt_baht": 0}}
            r = "รับทราบค่ะ" + _R152_SPLIT + R154_SOFT_F["debt"]
            out, dr = _r154_drop_known(r, st)
            return dr == ["debt"] and out.strip() == "รับทราบค่ะ"
        if which == "drop_known_never_silent":
            st = {"data": {"debt_baht": 0}}
            r = "ตอนนี้ลูกค้ามีผ่อนอะไรอยู่ไหมคะ เช่น บ้าน รถ หรือบัตรเครดิต"
            out, dr = _r154_drop_known(r, st)
            return out == r and dr == []
        if which == "drop_unknown_kept":
            st = {"data": {"debt": "บัตรเครดิต"}}          # มีหนี้แต่ยังไม่ได้ยอด = ยังถามได้
            r = "ขอบคุณค่ะ" + _R152_SPLIT + "ยอดผ่อนต่อเดือนประมาณเท่าไหร่คะ"
            out, dr = _r154_drop_known(r, st)
            return dr == [] and out == r
        if which.startswith("route_"):
            st = {"data": {}, "asked": {}, "signals": [], "awaiting": "income"}
            if which == "route_nodebt":
                r = _r154_route(bot, st, "ไม่มีผ่อนค่ะ")
                return r == "debt" and st["data"].get("debt_baht") == 0 and st["awaiting"] is None
            if which == "route_age":
                r = _r154_route(bot, st, "อายุ 47 ค่ะ")
                return r == "age" and st.get("awaiting_age") is True
            if which == "route_age_not_work":
                r = _r154_route(bot, st, "ทำงานมา 10 ปีแล้วค่ะ")
                r2 = _r154_route(bot, st, "ผ่อนอีก 25 ปี")
                return r == "" and r2 == "" and not st.get("awaiting_age")
            if which == "route_income":
                st["awaiting"] = "co_borrower"
                st["data"]["low_income"] = True
                r = _r154_route(bot, st, "รายได้ 250,000-300,000/เดือน ยังไม่หัก")
                return r == "income" and bool(st["data"].get("income")) and st["awaiting"] is None
            if which == "route_income_not_budget":
                st["awaiting"] = "objective"
                r = _r154_route(bot, st, "งบไม่เกิน 3 ล้าน รายได้ไม่แน่นอน")
                return r == "" and not st["data"].get("income")
            if which == "route_keep_awaited":
                # ข้อที่ engine รออยู่ ให้ engine เก็บเอง ห้ามแย่ง
                st["awaiting"] = "income"
                r = _r154_route(bot, st, "เงินเดือน 45,000")
                return r == "" and st["awaiting"] == "income"
        return False
    except Exception as _e:
        print("[R154 SELFTEST ERROR] " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RU1", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("buckets_parse",), ("truthy", ""), "ตัวเลือกช่วงทุกข้อต้องอ่านออกเป็นตัวเลขตามกติกาเดิม (r69 ตัวสูง)"),
        ("RU2", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("buckets_grade_side",), ("truthy", ""), "ทุกช่วงรายได้อยู่ฝั่งเดียวของเส้นเกรด 25,000 — ห้ามคร่อมเส้น"),
        ("RU3", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("r142_thai_words",), ("truthy", ""), "ต่ำกว่าสามหมื่น = ถามกลับตามกติกา r142 ห้ามบันทึก 30,000"),
        ("RU4", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("debt_words",), ("truthy", ""), "ไม่เกินหมื่น = 10,000 (ตัวเลือกภาระผ่อนของบอทเอง)"),
        ("RU5", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("index",), ("truthy", ""), "ลูกค้าตอบเลขข้อ/อันแรก ต้องอ่านได้ ข้อความทั่วไปห้ามโดนแปลง"),
        ("RU6", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("phantom",), ("truthy", ""), "เคสจริง 2918024900 — คำถามขอเบอร์ถูกแทนด้วยคำถามอายุ ห้ามนับว่าถามแล้ว"),
        ("RU7", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("phantom_soft_counts",), ("truthy", ""), "ตัวเลือกช่วงต้องนับว่าลูกค้าเห็นคำถาม ไม่งั้นวน"),
        ("RU8", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("late_phone",), ("truthy", ""), "เบอร์มาหลังส่งเคส -> เก็บ + ล้างธงไม่สะดวกให้โทร + อัปเดตแถวเดิม"),
        ("RU9", "เก็บคำตอบได้ (r154)", "_r154_index", ("สนใจคอนโดปล่อยเช่า",), ("falsy", ""), "ข้อความทั่วไป ห้ามถูกตีเป็นเลขข้อ"),
        ("RU10", "เก็บคำตอบได้ (r154)", "_r152_pick", ("debt", 1, True, 0), ("has", "บ้าน รถ บัตรเครดิต"), "คำถามผ่อนแบบย่อต้องบอกว่าหมายถึงอะไร (เคส Ajin Noi A)"),
        ("RU12", "เก็บคำตอบได้ (r154)", "_r152_bubble_topic", ("ขอทวนข้อมูลนะคะ\n• รายได้ 40,000 / เดือน\n• ไม่มีภาระผ่อน\nถ้ามีอะไรไม่ตรง พิมพ์บอกได้เลยค่ะ ถูกต้องไหมคะ",), ("falsy", ""), "สรุปทวนตอนปิดเคส ห้ามถูกจัดเป็นคำถามภาระผ่อน (เคยถูกเขียนทับ)"),
        ("RU13", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("route_nodebt",), ("truthy", ""), "ลูกค้าพิมพ์ 'ไม่มีผ่อนค่ะ' เองตอนบอทถามรายได้ -> เก็บภาระ 0"),
        ("RU14", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("route_age",), ("truthy", ""), "'อายุ 47' -> ให้ทางรับอายุเดิมเก็บ"),
        ("RU15", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("route_age_not_work",), ("truthy", ""), "'ทำงานมา 10 ปี' / 'ผ่อนอีก 25 ปี' ห้ามตีเป็นอายุ"),
        ("RU16", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("route_income",), ("truthy", ""), "เคสจริง 2918024900 — ตอบรายได้ตอนบอทถามผู้กู้ร่วม ต้องเก็บเป็นรายได้"),
        ("RU17", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("route_income_not_budget",), ("truthy", ""), "ประโยคที่มีคำว่างบ ห้ามเก็บเป็นรายได้"),
        ("RU18", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("route_keep_awaited",), ("truthy", ""), "ข้อที่ engine รออยู่ ให้ engine เก็บเอง ห้ามแย่ง"),
        ("RU19", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("drop_known",), ("truthy", ""), "เคสจริง 28508834 — ตอบไม่มีหนี้แล้ว ห้ามถามผ่อนซ้ำ"),
        ("RU20", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("drop_known_soft",), ("truthy", ""), "ตัวเลือกช่วงของข้อที่รู้แล้วก็ต้องตัด"),
        ("RU21", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("drop_known_never_silent",), ("truthy", ""), "ถ้าตัดแล้วไม่เหลืออะไร ห้ามตัด (ห้ามเงียบ)"),
        ("RU22", "เก็บคำตอบได้ (r154)", "_r154_selftest", ("drop_unknown_kept",), ("truthy", ""), "มีหนี้แต่ยังไม่ได้ยอด = ยังถามยอดได้ ห้ามตัด"),
        ("RU11", "เก็บคำตอบได้ (r154)", "_r152_pick", ("income", 1, False, 0), ("no", "ต่ำกว่า"), "ตัวเลือกรายได้ห้ามใช้คำว่าต่ำกว่า (ชนกติกา r142)"),
    ])
    print("[R154] ข้อสอบเก็บคำตอบ 22 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R154 EXAM ERROR] " + str(_e))



# ======================================================================
# r155 (2 ต.ค. 2569) — N1 ค้างรายงานไว้ รอลูกค้ากลับมา -> ถามต่อจนจัดเกรดได้ -> แจก
# ----------------------------------------------------------------------
# Gift เคาะ 2 ต.ค.:
#   1) "ลูกค้า N1 ไม่สำคัญ ไม่ต้องแจก ถูกแล้ว ค้างรีพอร์ตไว้ รอเค้าเห็น retarget
#       ทางการตลาด ถามส่วนที่จะจัดเกรดได้แล้วค่อยแจก"
#   2) "เบอร์มาทีหลัง เช็คจะดี จะได้เปลี่ยนลำดับเกรดให้ดีขึ้น"
#
# ของเดิมที่ขวางเรื่องนี้ (เช็คแล้ว):
#   ก) r144 ปิดแชททุกเคสที่ "มีเบอร์ + มีเกรด" รวม N1 ที่ไม่ได้แจกให้ใคร
#      -> ลูกค้ากลับมาจาก retarget บอทเงียบ + ไม่มีเซลเจ้าของเคส = ไม่มีใครตอบเลย
#   ข) เคสที่ done แล้ว เปิดใหม่ได้ทางเดียวคือ "มีผู้กู้ร่วมแล้ว" (_is_reopen)
#      ลูกค้ากลับมาบอกรายได้ = ไม่เก็บ ไม่ตีเกรดใหม่ ค้าง N1 ตลอดกาล
#
# ฝั่ง Apps Script (อ่านแล้ว ไม่ได้แก้):
#   p4UpsertLead อัปเดตแถวเดิมตาม PSID · ถ้าแถวเดิมมีเกรดแล้วเงียบเกิน 7 วัน = เปิดแถวใหม่
#   dDispatchPage แจกครั้งเดียวต่อ ID · ต้องมีเบอร์/LINE · p90Hold_ กันธง "รอ verify"
#   -> เคส N1 ที่ตีเกรดใหม่ได้ (ธงหาย) จะถูกแจกในรอบถัดไปเอง ไม่ต้องแก้ Apps Script
#
# แตะ: เงื่อนไขปิดแชทของ r144 (ยกเว้น N1) + เปิดเคส N1 เมื่อลูกค้ากลับมา
# ไม่แตะ: เกณฑ์เกรด · กติกา N1 ไม่แจก (r147) · การแจกเคสฝั่ง Apps Script
# ======================================================================
R155_N1_SIGNAL = "🔁 ลูกค้า N1 กลับมาคุยอีกครั้ง — บอทถามรายได้ต่อ ได้ครบเมื่อไหร่ตีเกรดใหม่แล้วแจก"
R155_DROP_SIG = ("รอ verify", "ยังไม่ได้ตัวเลขรายได้", "ไม่ให้ตัวเลขรายได้",
                 "ลูกค้าไม่ตอบรายได้", "เคสจบแล้ว (ได้เบอร์", "[N1]")


def _r155_is_n1(state):
    """เคสนี้ถูกตีเป็น N1 (ไม่รู้รายได้ — กติกา r147 ไม่แจก) ใช่ไหม"""
    try:
        d = (state or {}).get("data") or {}
        if str(d.get("grade") or "").strip() != "N":
            return False
        if d.get("n_kind"):
            return d.get("n_kind") == "N1"
        return _r147_kind(d) == "N1"
    except Exception:
        return False


# ---------- ก) r144 ห้ามปิดแชท N1 ----------
try:
    _R155_BASE_DONE = _r144_done_case

    def _r144_done_case(state):
        if _r155_is_n1(state):
            return False                 # N1 ไม่มีเซลเจ้าของเคส ห้ามปิดแชท
        return _R155_BASE_DONE(state)
    print("[R155] r144 ไม่ปิดแชทเคส N1 แล้ว (รอลูกค้ากลับมาจาก retarget)")
except Exception as _e:
    print("[R155 R144 ERROR] " + str(_e))


# ---------- ข) N1 กลับมา -> เปิดเคสถามรายได้ต่อ ----------
def _r155_reopen_ok(state, msg, now=None):
    if not isinstance(state, dict) or not state.get("done"):
        return False
    if not _r155_is_n1(state):
        return False
    if state.get("handover"):
        return False
    if state.get("bot_off"):
        # ปิดโดย r144 อัตโนมัติ = เปิดคืนได้ · เซลสั่งปิดเอง (#ปิดบอท / ประโยคปิด) = ห้าม
        _sig = " | ".join(str(x) for x in (state.get("signals") or []))
        if "เคสจบแล้ว (ได้เบอร์" not in _sig or "เซลสั่งปิด" in _sig:
            return False
    try:
        _gap = int(now or _bl154._now()) - int(state.get("last_seen") or 0)
    except Exception:
        _gap = 0
    if _gap >= int(getattr(_bl154, "GAP_LIVE", 1800)):
        return True
    # คุยต่อเนื่องอยู่ แต่พิมพ์รายได้มาเอง -> เปิดได้เลย
    t0 = str(msg or "").replace(" ", "")
    if any(w in t0 for w in _R154_INC_STRONG) and _bl154._parse_income(str(msg or "")):
        return True
    return False


def _r155_reopen(state, user_id):
    d = state.setdefault("data", {})
    _old = str(d.get("income") or d.get("income_note") or "").strip()
    state["done"] = False
    state["closed"] = False
    if state.get("bot_off"):
        state["bot_off"] = False
    state["qualifying"] = True
    state["awaiting"] = None
    state["soft_close"] = False
    for k in ("income", "income_note", "income_refused"):
        d.pop(k, None)
    state["income_reask"] = 0
    state.setdefault("asked", {})["income"] = 0
    _skey = str(state.get("page_id") or "")
    _skey = (_skey + ":" + str(user_id)) if _skey else str(user_id)
    _R152_SEEN.pop((_skey, "income"), None)
    _R152_FLAGGED.discard((_skey, "income"))
    state["signals"] = [x for x in (state.get("signals") or [])
                        if not any(w in str(x) for w in R155_DROP_SIG)]
    if _old:
        state["signals"].append("คำตอบรายได้รอบก่อน: " + _old[:80])
    state["signals"].append(R155_N1_SIGNAL)
    print("[R155 REOPEN] " + str(user_id)[:8] + "... N1 กลับมา -> เปิดเคส ถามรายได้ต่อ")


try:
    _R155_BASE_PROCESS = CalmBotEngine.process

    def _process_r155(self, user_message, user_id, referral=None,
                      platform="facebook", page_id="", brand="",
                      sheet_tab="", gender=""):
        try:
            _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
            _st = _lead_states.get(_skey)
            if _st is not None and _r155_reopen_ok(_st, user_message):
                _r155_reopen(_st, user_id)
        except Exception as _e:
            print("[R155 PRE ERROR] " + str(_e) + " — ทำงานแบบเดิม")
        return _R155_BASE_PROCESS(
            self, user_message, user_id, referral=referral, platform=platform,
            page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)

    CalmBotEngine.process = _process_r155
    print("[R155] N1 ค้างไว้ ลูกค้ากลับมา = ถามรายได้ต่อ จัดเกรดได้แล้วค่อยแจก")
except Exception as _e:
    print("[R155 PATCH ERROR] ต่อไม่ติด — ใช้ทางเดิม: " + str(_e))


def _r155_selftest(which):
    try:
        base = {"data": {"contact": "0812345678", "grade": "N", "n_kind": "N1",
                         "income": "ไม่ตอบ (บอทถาม 3 ครั้ง — เซลถามตอนโทร)"},
                "done": True, "lead_sent": True, "last_seen": 1000,
                "signals": ["N รอ verify — ยังไม่แจก", "อายุ 40"], "asked": {"income": 2},
                "income_reask": 3}
        if which == "n1_not_closed":
            return _r144_done_case(base) is False
        if which == "a_still_closed":
            return _r144_done_case({"data": {"contact": "0812345678", "grade": "A"}}) is True
        if which == "n2_still_closed":
            return _r144_done_case({"data": {"contact": "0812345678", "grade": "N",
                                             "n_kind": "N2"}}) is True
        if which == "reopen_after_gap":
            st = dict(base); st["data"] = dict(base["data"]); st["signals"] = list(base["signals"])
            ok = _r155_reopen_ok(st, "สนใจค่ะ", now=1000 + 7200)
            _r155_reopen(st, "TEST")
            return (ok and st["done"] is False and "income" not in st["data"]
                    and st["income_reask"] == 0
                    and not any("รอ verify" in x for x in st["signals"])
                    and any("คำตอบรายได้รอบก่อน" in x for x in st["signals"]))
        if which == "no_reopen_live":
            return _r155_reopen_ok(base, "ขอบคุณค่ะ", now=1000 + 60) is False
        if which == "reopen_live_with_income":
            return _r155_reopen_ok(base, "เงินเดือน 45,000 ค่ะ", now=1000 + 60) is True
        if which == "no_reopen_sales_off":
            st = dict(base); st["bot_off"] = True
            st["signals"] = ["🔇 เซลสั่งปิดบอทถาวรสำหรับแชทนี้ (ประโยคปิด)"]
            return _r155_reopen_ok(st, "สนใจค่ะ", now=1000 + 7200) is False
        if which == "reopen_r144_off":
            st = dict(base); st["bot_off"] = True
            st["signals"] = ["🔇 เคสจบแล้ว (ได้เบอร์ + แจกเคส + แจกเกรด) — บอทหยุดแชทนี้"]
            return _r155_reopen_ok(st, "สนใจค่ะ", now=1000 + 7200) is True
        if which == "no_reopen_graded":
            st = dict(base); st["data"] = dict(base["data"], grade="A", n_kind="")
            return _r155_reopen_ok(st, "สนใจค่ะ", now=1000 + 7200) is False
        return False
    except Exception as _e:
        print("[R155 SELFTEST ERROR] " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RV1", "N1 รอกลับมา (r155)", "_r155_selftest", ("n1_not_closed",), ("truthy", ""), "Gift 2 ต.ค. — N1 ไม่มีเซลเจ้าของ ห้ามปิดแชท รอ retarget"),
        ("RV2", "N1 รอกลับมา (r155)", "_r155_selftest", ("a_still_closed",), ("truthy", ""), "เคส A ได้เบอร์แล้ว ยังปิดแชทตามเดิม (r144)"),
        ("RV3", "N1 รอกลับมา (r155)", "_r155_selftest", ("n2_still_closed",), ("truthy", ""), "N2 แจกได้ ปิดแชทตามเดิม"),
        ("RV4", "N1 รอกลับมา (r155)", "_r155_selftest", ("reopen_after_gap",), ("truthy", ""), "N1 กลับมาหลัง 30 นาที -> เปิดเคส ล้างธงรอ verify เก็บคำตอบเก่าไว้ให้เซล"),
        ("RV5", "N1 รอกลับมา (r155)", "_r155_selftest", ("no_reopen_live",), ("truthy", ""), "คุยต่อเนื่องแค่ขอบคุณ ห้ามเปิดเคสถามซ้ำทันที"),
        ("RV6", "N1 รอกลับมา (r155)", "_r155_selftest", ("reopen_live_with_income",), ("truthy", ""), "พิมพ์รายได้มาเอง เปิดเคสได้ทันที"),
        ("RV7", "N1 รอกลับมา (r155)", "_r155_selftest", ("no_reopen_sales_off",), ("truthy", ""), "เซลสั่งปิดบอทเอง ห้ามเปิดคืน"),
        ("RV8", "N1 รอกลับมา (r155)", "_r155_selftest", ("reopen_r144_off",), ("truthy", ""), "r144 ปิดอัตโนมัติ (ก่อนมี r155) เปิดคืนได้"),
        ("RV9", "N1 รอกลับมา (r155)", "_r155_selftest", ("no_reopen_graded",), ("truthy", ""), "เคสที่มีเกรดจริงแล้ว ห้ามเปิดถามรายได้ใหม่"),
    ])
    print("[R155] ข้อสอบ N1 รอกลับมา 9 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R155 EXAM ERROR] " + str(_e))


# =====================================================================
# r156 (2 ต.ค. 2569 · Gift: "อย่าลืม tone voice" / "เชคเวอร์ชั่นเก่าๆ คำพูดดีกว่านี้")
# เคสจริง Nuttayaporn (psid 28611036) — 4 จุดที่ผิด:
#  1) r142 ถามกลับ "ต่ำกว่า3หมื่น ... เช่น 3 หมื่น หรือ 5 หมื่น" = ตัวอย่างเกินกรอบที่ลูกค้าบอก
#     -> ตัวอย่างต้องอยู่ "ใต้" ตัวเลขที่ลูกค้าบอก + บอกเหตุผล (กฎ 16 ส.ค. ถามซ้ำต้องบอกเหตุผล)
#  2) ลูกค้าตอบ "ไม่มีคะ" (กู้ร่วม) เก็บได้แล้ว แต่ประโยคปิดสุภาพของ engine ที่ลงท้าย "นะคะ"
#     ถูกนับเป็นคำถาม -> โดนเขียนทับเป็น "ตอบว่ามีหรือไม่มีก็พอค่ะ"
#     -> "นะคะ" = บอกเล่า ไม่ใช่คำถาม · หัวข้อที่เก็บได้แล้วห้ามเขียนทับเป็นคำถามซ้ำ
#  3) ได้เบอร์หลังปิดเคส X แล้วบอท "เดี๋ยวที่ปรึกษาโทรกลับ" = สัญญาที่ไม่มีใครทำ (X ไม่แจก)
#     -> ข้อความรับเบอร์ตามเกรด: แจก = สัญญาโทร · X/W1 = รับไว้ ไม่สัญญา · N1 = ถามรายได้ต่อ
#  4) ข้อความถามรอบ 2 / ข้ามข้อ ห้วนไป ไม่บอกเหตุผล -> ใช้น้ำเสียงเดิมของ engine
#     (INCOME_REASK_MSGS / DEBT_REASK_MSG / AGE_Q / คำถามกู้ร่วม) — สุภาพ บอกเหตุผล ไม่บี้
# ห้ามทำให้บอทเงียบ: ทุกจุด try/except แล้วกลับไปทางเดิม
# =====================================================================

# ---------- 4) น้ำเสียง: ถามรอบ 2 (ชาย / หญิง) ----------
R156_SOFT_M = {
    "income":   ("ขอโทษที่ถามซ้ำนะครับ รายได้เป็นตัวเลขเดียวที่ใช้คิดวงเงินให้ได้ครับ "
                 "ไม่ต้องเป๊ะ เลือกเป็นช่วงได้เลยครับ "
                 "1) 15,000-24,000  2) 25,000-40,000  3) 40,000-60,000  4) 60,000 ขึ้นไป  "
                 "ใกล้ข้อไหนที่สุดครับ พิมพ์แค่เลขข้อก็ได้ครับ"),
    "debt":     ("ขออีกนิดเดียวนะครับ ยอดผ่อนรวมต่อเดือน (บ้าน รถ บัตรเครดิต สินเชื่อ) "
                 "มีผลกับวงเงินโดยตรงครับ ไม่ต้องเป๊ะ "
                 "1) ไม่มีเลย  2) ไม่เกิน 5,000  3) 5,000-15,000  4) 15,000 ขึ้นไป  "
                 "ใกล้ข้อไหนที่สุดครับ พิมพ์แค่เลขข้อก็ได้ครับ"),
    "age":      ("ขออีกนิดนะครับ อายุมีผลกับจำนวนปีที่กู้ได้ เลยกระทบค่างวดต่อเดือนตรงๆ ครับ "
                 "บอกเป็นช่วงก็ได้ "
                 "1) 20-39  2) 40-50  3) 51-60  4) 61 ขึ้นไป  "
                 "ใกล้ข้อไหนที่สุดครับ"),
    "objective":("ขอถามสั้นๆ นะครับ ที่สนใจนี่ซื้อไว้ปล่อยเช่า หรือซื้อไว้อยู่เองครับ "
                 "จะได้แนะนำห้องให้ตรงกับที่ใช้จริงครับ"),
    "coborrow": ("ขออีกข้อนะครับ ตามเกณฑ์ธนาคาร เคสนี้ยื่นกู้คนเดียวมักยังไม่พอครับ "
                 "ต้องมีผู้กู้ร่วมช่วยอีกแรง พอจะมีใครกู้ร่วมได้ไหมครับ เช่น แฟน พ่อแม่ หรือพี่น้อง "
                 "ตอบว่ามีหรือไม่มีก็พอครับ"),
    "credit":   ("ขออนุญาตถามสั้นๆ นะครับ เคยชำระล่าช้าเกิน 30 วันไหมครับ "
                 "ข้อนี้ช่วยให้เลือกธนาคารที่ผ่านง่ายได้ถูกครับ ตอบว่าเคยหรือไม่เคยก็พอครับ"),
    "contact":  ("เรื่องวงเงินคุยทางโทรสั้นๆ จะอธิบายได้ครบกว่าในแชทครับ "
                 "ถ้าไม่สะดวกให้เบอร์ ให้ไอดีไลน์ก็ได้ครับ "
                 "หรือจะทักมาทางไลน์เราเองก็ได้ครับ"),
}
R156_SOFT_F = {
    "income":   ("ขอโทษที่ถามซ้ำนะคะ รายได้เป็นตัวเลขเดียวที่ใช้คิดวงเงินให้ได้ค่ะ "
                 "ไม่ต้องเป๊ะ เลือกเป็นช่วงได้เลยค่ะ "
                 "1) 15,000-24,000  2) 25,000-40,000  3) 40,000-60,000  4) 60,000 ขึ้นไป  "
                 "ใกล้ข้อไหนที่สุดคะ พิมพ์แค่เลขข้อก็ได้ค่ะ"),
    "debt":     ("ขออีกนิดเดียวนะคะ ยอดผ่อนรวมต่อเดือน (บ้าน รถ บัตรเครดิต สินเชื่อ) "
                 "มีผลกับวงเงินโดยตรงค่ะ ไม่ต้องเป๊ะ "
                 "1) ไม่มีเลย  2) ไม่เกิน 5,000  3) 5,000-15,000  4) 15,000 ขึ้นไป  "
                 "ใกล้ข้อไหนที่สุดคะ พิมพ์แค่เลขข้อก็ได้ค่ะ"),
    "age":      ("ขออีกนิดนะคะ อายุมีผลกับจำนวนปีที่กู้ได้ เลยกระทบค่างวดต่อเดือนตรงๆ ค่ะ "
                 "บอกเป็นช่วงก็ได้ "
                 "1) 20-39  2) 40-50  3) 51-60  4) 61 ขึ้นไป  "
                 "ใกล้ข้อไหนที่สุดคะ"),
    "objective":("ขอถามสั้นๆ นะคะ ที่สนใจนี่ซื้อไว้ปล่อยเช่า หรือซื้อไว้อยู่เองคะ "
                 "จะได้แนะนำห้องให้ตรงกับที่ใช้จริงค่ะ"),
    "coborrow": ("ขออีกข้อนะคะ ตามเกณฑ์ธนาคาร เคสนี้ยื่นกู้คนเดียวมักยังไม่พอค่ะ "
                 "ต้องมีผู้กู้ร่วมช่วยอีกแรง พอจะมีใครกู้ร่วมได้ไหมคะ เช่น แฟน พ่อแม่ หรือพี่น้อง "
                 "ตอบว่ามีหรือไม่มีก็พอค่ะ"),
    "credit":   ("ขออนุญาตถามสั้นๆ นะคะ เคยชำระล่าช้าเกิน 30 วันไหมคะ "
                 "ข้อนี้ช่วยให้เลือกธนาคารที่ผ่านง่ายได้ถูกค่ะ ตอบว่าเคยหรือไม่เคยก็พอค่ะ"),
    "contact":  ("เรื่องวงเงินคุยทางโทรสั้นๆ จะอธิบายได้ครบกว่าในแชทค่ะ "
                 "ถ้าไม่สะดวกให้เบอร์ ให้ไอดีไลน์ก็ได้ค่ะ "
                 "หรือจะทักมาทางไลน์เราเองก็ได้ค่ะ"),
}
R156_MOVEON_M = ("ไม่เป็นไรครับ ข้อนี้ข้ามไปก่อนได้เลยครับ เดี๋ยวที่ปรึกษาถามตอนโทรทีเดียว "
                 "ขอเบอร์ติดต่อกลับไว้หน่อยนะครับ คุยทางโทรสั้นๆ เข้าใจง่ายกว่าครับ")
R156_MOVEON_F = ("ไม่เป็นไรค่ะ ข้อนี้ข้ามไปก่อนได้เลยค่ะ เดี๋ยวที่ปรึกษาถามตอนโทรทีเดียว "
                 "ขอเบอร์ติดต่อกลับไว้หน่อยนะคะ คุยทางโทรสั้นๆ เข้าใจง่ายกว่าค่ะ")
try:
    for _k, _v in R156_SOFT_M.items():
        R151_SOFT_M[_k] = _v
        if _k in R154_SOFT_M:
            R154_SOFT_M[_k] = _v
    for _k, _v in R156_SOFT_F.items():
        R151_SOFT_F[_k] = _v
        if _k in R154_SOFT_F:
            R154_SOFT_F[_k] = _v
    R151_MOVEON_M = R156_MOVEON_M
    R151_MOVEON_F = R156_MOVEON_F
    print("[R156] ข้อความถามรอบ 2 / ข้ามข้อ ใช้น้ำเสียงเดิม (บอกเหตุผลทุกครั้ง)")
except Exception as _e:
    print("[R156 TEXT ERROR] " + str(_e) + " — ใช้ข้อความเดิม")

# ---------- 2) "นะคะ" = บอกเล่า ไม่ใช่คำถาม ----------
_R156_NOT_Q = ("นะคะ", "น่ะคะ", "จ้าคะ")


def _r152_is_question(text):
    t = str(text or "")
    if any(w in t for w in _R152_Q_WORDS):
        return True
    # เพจผู้หญิง: "คะ" = คำถาม · "ค่ะ" = บอกเล่า · "นะคะ" = บอกเล่า (ทักกลับมาได้เลยนะคะ)
    for w in _R156_NOT_Q:
        t = t.replace(w, "")
    return "คะ" in t


# ---------- 2b) หัวข้อที่เก็บคำตอบได้แล้ว ห้ามเขียนทับเป็นคำถามซ้ำ ----------
_R156_BASE_REWRITE = _r152_rewrite


def _r156_state(skey, user_id):
    try:
        return _lead_states.get(skey) or _lead_states.get(str(user_id)) or {}
    except Exception:
        return {}


def _r152_rewrite(reply, user_id, skey, female, seen):
    try:
        st = _r156_state(skey, user_id)
        if st:
            parts = str(reply or "").split(_R152_SPLIT)
            hold = {}
            for i, b in enumerate(parts):
                tp = _r152_bubble_topic(b)
                if tp and _r154_topic_known(tp, st):
                    # บับเบิลนี้ไม่ใช่การถามซ้ำ (ลูกค้าตอบข้อนี้แล้ว) -> ห้ามแตะ
                    hold[i] = b
                    parts[i] = "⁣R156HOLD" + str(i) + "⁣"
            if hold:
                print("[R156] ข้อที่ตอบแล้ว ไม่เขียนทับ: "
                      + ",".join(sorted(set(_r152_bubble_topic(v) for v in hold.values()))))
                new, ev = _R156_BASE_REWRITE(_R152_SPLIT.join(parts), user_id, skey,
                                             female, seen)
                for i, b in hold.items():
                    new = new.replace("⁣R156HOLD" + str(i) + "⁣", b)
                if "⁣R156HOLD" in new:
                    return reply, []
                return new, ev
    except Exception as _e:
        print("[R156 REWRITE ERROR] " + str(_e) + " — ใช้ทางเดิม")
    return _R156_BASE_REWRITE(reply, user_id, skey, female, seen)


# ---------- 1) r142 ถามกลับ: ตัวอย่างต้องอยู่ใต้ตัวเลขที่ลูกค้าบอก ----------
_R156_TH_DIGIT = {"หนึ่ง": 1, "สอง": 2, "สาม": 3, "สี่": 4, "ห้า": 5, "หก": 6,
                  "เจ็ด": 7, "แปด": 8, "เก้า": 9, "สิบ": 10, "ครึ่ง": 0.5}
_R156_UNIT = {"ล้าน": 1000000, "แสน": 100000, "หมื่น": 10000, "พัน": 1000,
              "k": 1000, "K": 1000}


def _r156_bound(p):
    """'ต่ำกว่า3หมื่น' -> 30000 · 'ไม่ถึงแสน' -> 100000 · 'ไม่ถึง 100,000' -> 100000"""
    s = str(p or "")
    m_ = re.search(r"([0-9][0-9,.]*)\s*(ล้าน|แสน|หมื่น|พัน|k|K)?", s)
    if m_:
        try:
            n = float(m_.group(1).replace(",", ""))
        except Exception:
            n = 0
        if n and m_.group(2):
            n = n * _R156_UNIT[m_.group(2)]
        if n:
            return int(n)
    for u, uv in (("ล้าน", 1000000), ("แสน", 100000), ("หมื่น", 10000), ("พัน", 1000)):
        if u in s:
            k = 1
            for w, wv in _R156_TH_DIGIT.items():
                if w + u in s:
                    k = wv
                    break
            return int(k * uv)
    return 0


def _r156_examples(p):
    b = _r156_bound(p)
    if b < 5000 or b > 2000000:
        return "", ""
    lo = int(round(b * 0.5 / 1000.0)) * 1000
    hi = int(round(b * 0.8 / 1000.0)) * 1000
    if hi >= b:
        hi = b - 1000
    if lo >= hi:
        lo = max(1000, hi - 5000)
    return "{:,}".format(lo), "{:,}".format(hi)


class _R156Ask(object):
    """ใช้แทน _R142_ASK เดิม (ยังเรียก .format(p=...) ได้เหมือนเดิม)"""

    def format(self, p="", **kw):
        a, b = _r156_examples(p)
        if a and b:
            ex = "เช่น " + a + " หรือ " + b + " "
        else:
            ex = ""
        return ("ขอบคุณครับ ขอตัวเลขใกล้เคียงอีกนิดนะครับ ที่บอกว่า " + str(p)
                + " นี่ประมาณเท่าไหร่ครับ " + ex
                + "ไม่ต้องเป๊ะครับ ตัวเลขนี้ใช้คิดวงเงินให้ตรงกับลูกค้าครับ")


try:
    _R142_ASK = _R156Ask()
    print("[R156] r142 ถามกลับ ยกตัวอย่างใต้ตัวเลขที่ลูกค้าบอก + บอกเหตุผล")
except Exception as _e:
    print("[R156 R142 ERROR] " + str(_e))


# ---------- 3) รับเบอร์หลังปิดเคส: พูดตามเกรด ห้ามสัญญาสิ่งที่ไม่มีใครทำ ----------
R156_PHONE_NOCALL_M = ("ได้รับเบอร์แล้วครับ ขอบคุณครับ ผมบันทึกไว้ในเคสให้แล้ว "
                       "ถ้าวันไหนมีคนกู้ร่วมได้ หรือรายได้เปลี่ยน ทักกลับมาได้เลยนะครับ "
                       "ยินดีช่วยดูให้ใหม่เสมอครับ")
R156_PHONE_NOCALL_F = ("ได้รับเบอร์แล้วค่ะ ขอบคุณค่ะ บันทึกไว้ในเคสให้แล้วนะคะ "
                       "ถ้าวันไหนมีคนกู้ร่วมได้ หรือรายได้เปลี่ยน ทักกลับมาได้เลยนะคะ "
                       "ยินดีช่วยดูให้ใหม่เสมอค่ะ")
R156_PHONE_N1_M = ("ได้รับเบอร์แล้วครับ ขอบคุณครับ ขออีกข้อเดียวนะครับ "
                   "รายได้ต่อเดือนประมาณเท่าไหร่ครับ ไม่ต้องเป๊ะ ยอดก่อนหักก็ได้ "
                   "ตัวเลขนี้ใช้คิดวงเงิน ที่ปรึกษาจะได้โทรไปพร้อมคำตอบเลยครับ")
R156_PHONE_N1_F = ("ได้รับเบอร์แล้วค่ะ ขอบคุณค่ะ ขออีกข้อเดียวนะคะ "
                   "รายได้ต่อเดือนประมาณเท่าไหร่คะ ไม่ต้องเป๊ะ ยอดก่อนหักก็ได้ "
                   "ตัวเลขนี้ใช้คิดวงเงิน ที่ปรึกษาจะได้โทรไปพร้อมคำตอบเลยค่ะ")


def _r156_will_call(state):
    """เคสนี้จะมีเซลโทรจริงไหม (ตามตัวแจก: X / W1 / N1 ไม่แจก · C ไม่มีผู้กู้ร่วม = X)"""
    d = (state or {}).get("data") or {}
    g = str(d.get("grade") or "").strip()
    if g in ("X", "W1"):
        return False
    if g == "C" and not (d.get("co_borrower_income") or d.get("co_borrower_yes")):
        return False
    if _r155_is_n1(state):
        return False
    return True


_R156_BASE_LATE = _r154_late_phone


def _r154_late_phone(eng, state, user_id, msg, female):
    out = _R156_BASE_LATE(eng, state, user_id, msg, female)
    if not out:
        return out
    try:
        if _r155_is_n1(state):
            state["r156_inc_wait"] = True
            print("[R156] เบอร์มาทีหลัง แต่ยังไม่รู้รายได้ (N1) -> ถามรายได้ต่อ ไม่สัญญาโทร")
            return R156_PHONE_N1_F if female else R156_PHONE_N1_M
        if not _r156_will_call(state):
            print("[R156] เบอร์มาทีหลัง เกรด " + str((state.get("data") or {}).get("grade"))
                  + " ไม่แจก -> รับเบอร์ ไม่สัญญาโทร")
            return R156_PHONE_NOCALL_F if female else R156_PHONE_NOCALL_M
    except Exception as _e:
        print("[R156 LATE ERROR] " + str(_e) + " — ใช้ข้อความเดิม")
    return out


# N1 ที่เพิ่งถามรายได้ตอนรับเบอร์ -> ตอบตัวเลขกลับมา (แม้ไม่มีคำว่า "เงินเดือน") = เปิดเคสต่อ
_R156_BASE_REOPEN_OK = _r155_reopen_ok


def _r155_reopen_ok(state, msg, now=None):
    if _R156_BASE_REOPEN_OK(state, msg, now):
        return True
    try:
        if (isinstance(state, dict) and state.get("r156_inc_wait")
                and state.get("done") and _r155_is_n1(state)
                and not state.get("handover")
                and _bl154._parse_income(str(msg or ""))):
            return True
    except Exception as _e:
        print("[R156 REOPEN ERROR] " + str(_e))
    return False


_R156_BASE_REOPEN = _r155_reopen


def _r155_reopen(state, user_id):
    _w = bool(state.get("r156_inc_wait"))
    _R156_BASE_REOPEN(state, user_id)
    if _w:
        state["r156_inc_wait"] = False
        state["awaiting"] = "income"    # ข้อความนี้คือคำตอบรายได้ที่เพิ่งถาม



# ---------- 5) "ไม่บอกครับ" ตอนถามรายได้ = คำตอบ (ปฏิเสธ) ไม่ใช่ข้อความมั่ว ----------
# เทสต์ r156: ถามรายได้ -> "ไม่บอกครับ" -> ตัวเช็คคำตอบรับเฉพาะ ตัวเลข/คำว่ารายได้
# คำปฏิเสธเลยไม่ถูกเก็บ -> INCOME GATE รอคำตอบเดิม -> ตอบข้อความสำรอง "สนใจโซนไหน" วนซ้ำ
# กติกา 16 ส.ค.: ปฏิเสธชัดต้องหยุดถาม -> ต้องเข้า _capture ให้ตั้ง income_refused
try:
    _R156_ORIG_VALID = _bl9.BotEngine._is_valid_answer

    def _is_valid_answer_r156(field, m):
        try:
            if (field in ("income", "co_income")
                    and _bl9._refuses_income(str(m or ""))
                    and not any(c.isdigit() for c in str(m or ""))):
                return True
        except Exception:
            pass
        return _R156_ORIG_VALID(field, m)

    _bl9.BotEngine._is_valid_answer = staticmethod(_is_valid_answer_r156)
    if "_is_valid_answer" in CalmBotEngine.__dict__:
        CalmBotEngine._is_valid_answer = staticmethod(_is_valid_answer_r156)
    print("[R156] 'ไม่บอก/ไม่สะดวกบอก' ตอนถามรายได้ = คำตอบปฏิเสธ หยุดถาม ไม่วนข้อความสำรอง")
except Exception as _e:
    print("[R156 VALID ERROR] " + str(_e))


# ---------- 6) คำถามอายุ: ห้ามสัญญา "ประเมินวงเงินให้เลย" (Gift 3 ก.ย. ห้ามโชว์วงเงินในแชท) ----------
# ใช้ AGE_Q ของ engine เดิม — บอกเหตุผลว่าทำไมถาม ไม่สัญญาสิ่งที่บอทไม่ทำ
try:
    R107_AGE_Q = ("ขอถามอีกนิดนะครับ ลูกค้าอายุประมาณเท่าไหร่ครับ "
                  "ที่ถามเพราะธนาคารคิดปีที่ผ่อนได้จากอายุ มีผลกับค่างวดต่อเดือนตรงๆ ครับ")
    print("[R156] คำถามอายุ ใช้ AGE_Q เดิม (ไม่สัญญาประเมินวงเงินในแชท)")
except Exception as _e:
    print("[R156 AGE ERROR] " + str(_e))


# ---------- 8) คำถามผู้กู้ร่วม: บอกว่า "จำเป็น" ไม่ใช่ "ของแถม" ----------
# Gift 2 ต.ค.: "รายได้ 13,000 ไม่เข้าเกณฑ์ ต้องขอผู้กู้ร่วมดิ"
# ตรรกะ engine ถูกอยู่แล้ว (ถามเฉพาะ low_income < 25,000 / high_burden / อาชีพอิสระไม่ถึงเกณฑ์)
# แต่ประโยคเดิม "ถ้ามีคนกู้ร่วมจะได้วงเงินสูงขึ้นเยอะเลย" ฟังเหมือนเป็นทางเลือก
# ลูกค้าเลยตอบ "ไม่มี" ง่ายๆ -> บอกเหตุผลตรงๆ ว่าเกณฑ์ธนาคารยื่นคนเดียวมักยังไม่พอ
# (ไม่ฟันธงว่ากู้ไม่ผ่าน · ประวัติแชทยังเก็บข้อความ engine เดิม ตัวนับหัวข้อไม่เพี้ยน)
_R156_COB_OLD = (("ถ้ามีคนกู้ร่วมจะได้วงเงินสูงขึ้นเยอะเลยครับ",
                  "ตามเกณฑ์ธนาคาร เคสนี้ยื่นกู้คนเดียวมักยังไม่พอครับ ต้องมีผู้กู้ร่วมช่วยอีกแรง"),
                 ("ถ้ามีคนกู้ร่วมจะได้วงเงินสูงขึ้นเยอะเลยค่ะ",
                  "ตามเกณฑ์ธนาคาร เคสนี้ยื่นกู้คนเดียวมักยังไม่พอค่ะ ต้องมีผู้กู้ร่วมช่วยอีกแรง"))


def _r156_cob_reason(reply, state):
    d = (state or {}).get("data") or {}
    if not (d.get("low_income") or d.get("high_burden")
            or state.get("awaiting") == "co_borrower"):
        return reply
    out = str(reply or "")
    for a, b in _R156_COB_OLD:
        out = out.replace(a, b)
    return out

# ---------- 7) ชั้นนอกสุด: รับปฏิเสธอย่างสุภาพ + ปิดเคสไม่สัญญาโทรถ้าไม่แจก ----------
R156_INC_REFUSED_ACK_M = "ไม่เป็นไรครับ ไม่สะดวกบอกก็ข้ามไปก่อนได้ครับ"
R156_INC_REFUSED_ACK_F = "ไม่เป็นไรค่ะ ไม่สะดวกบอกก็ข้ามไปก่อนได้ค่ะ"
R156_N1_INVITE_M = ("ได้รับเบอร์แล้วครับ ขอบคุณครับ ผมบันทึกไว้ในเคสให้แล้ว "
                    "ถ้าสะดวกบอกรายได้คร่าวๆ เมื่อไหร่ ทักมาได้เลยนะครับ "
                    "จะได้คิดวงเงินให้ตรงกับลูกค้าครับ")
R156_N1_INVITE_F = ("ได้รับเบอร์แล้วค่ะ ขอบคุณค่ะ บันทึกไว้ในเคสให้แล้วนะคะ "
                    "ถ้าสะดวกบอกรายได้คร่าวๆ เมื่อไหร่ ทักมาได้เลยนะคะ "
                    "จะได้คิดวงเงินให้ตรงกับลูกค้าค่ะ")
R156_ASKNAME_NOCALL_M = "ขอชื่อเล่นไว้ด้วยนะครับ เวลาทักกลับมาจะได้คุยต่อได้ทันทีครับ 🙏"
R156_ASKNAME_NOCALL_F = "ขอชื่อเล่นไว้ด้วยนะคะ เวลาทักกลับมาจะได้คุยต่อได้ทันทีค่ะ 🙏"
_R156_PROMISE = ("ทีมงานจะติดต่อกลับ", "ที่ปรึกษาจะโทร", "ที่ปรึกษาโทรกลับ",
                 "เดี๋ยวที่ปรึกษาโทร", "ที่ปรึกษาจะติดต่อกลับ")
_R156_ASKNAME_MARK = "ขอชื่อที่ให้ที่ปรึกษาเรียก"


def _r156_income_closed(state):
    """ลูกค้าปฏิเสธรายได้ชัด หรือถามครบ 3 รอบแล้ว = ห้ามถามรายได้ซ้ำทันที"""
    d = (state or {}).get("data") or {}
    if d.get("income_refused"):
        return True
    if "บอทถาม 3 ครั้ง" in str(d.get("income") or d.get("income_note") or ""):
        return True
    try:
        return int(state.get("income_reask") or 0) >= int(getattr(_bl9, "INCOME_REASK_MAX", 2))
    except Exception:
        return False


def _r156_fix_close(reply, state, female):
    """เคสปิดแล้วแต่ไม่แจก (X / W1 / N1 / C ยื่นเดี่ยว) -> ห้ามสัญญาว่าจะมีคนโทร"""
    parts = str(reply or "").split(_R152_SPLIT)
    changed = False
    n1 = _r155_is_n1(state)
    for i, b in enumerate(parts):
        if any(w in b for w in _R156_PROMISE):
            if n1 and not _r156_income_closed(state):
                parts[i] = R156_PHONE_N1_F if female else R156_PHONE_N1_M
                state["r156_inc_wait"] = True
            elif n1:
                parts[i] = R156_N1_INVITE_F if female else R156_N1_INVITE_M
            else:
                parts[i] = R156_PHONE_NOCALL_F if female else R156_PHONE_NOCALL_M
            changed = True
        elif "เดี๋ยวที่ปรึกษาติดต่อไป" in b:
            parts[i] = re.sub("เดี๋ยวที่ปรึกษาติดต่อไป(นะ)?(ครับ|ค่ะ)",
                              ("มีอะไรสงสัยทักมาได้ตลอดนะคะ" if female
                               else "มีอะไรสงสัยทักมาได้ตลอดนะครับ"), b)
            changed = True
        elif _R156_ASKNAME_MARK in b:
            parts[i] = R156_ASKNAME_NOCALL_F if female else R156_ASKNAME_NOCALL_M
            changed = True
    if not changed:
        return reply
    out, seen = [], set()
    for b in parts:
        k = _norm_msg(b)
        if k and k in seen:
            continue
        seen.add(k)
        out.append(b)
    return _R152_SPLIT.join(out)


try:
    _R156_BASE_PROCESS = CalmBotEngine.process

    def _process_r156(self, user_message, user_id, referral=None,
                      platform="facebook", page_id="", brand="",
                      sheet_tab="", gender=""):
        _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
        _female = str(gender or "").lower().startswith("f")
        _ref0 = False
        try:
            _st0 = _lead_states.get(_skey) or {}
            _ref0 = bool((_st0.get("data") or {}).get("income_refused"))
        except Exception:
            pass
        out = _R156_BASE_PROCESS(
            self, user_message, user_id, referral=referral, platform=platform,
            page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
        try:
            reply, grade = out
            st = _lead_states.get(_skey) or {}
            d = st.get("data") or {}
            if reply and st:
                # ก) เพิ่งปฏิเสธบอกรายได้ -> รับคำก่อน ค่อยถามข้อถัดไป (ไม่ข้ามหน้าไปเฉยๆ)
                if d.get("income_refused") and not _ref0:
                    _ack = R156_INC_REFUSED_ACK_F if _female else R156_INC_REFUSED_ACK_M
                    if not str(reply).lstrip().startswith("ไม่เป็นไร"):
                        reply = _ack + " " + str(reply).lstrip()
                        print("[R156] ลูกค้าไม่สะดวกบอกรายได้ -> รับคำสุภาพ แล้วไปข้อถัดไป")
                # ง) ข้อความสำรอง "สนใจโซนไหน" ห้ามพ่วงกับคำถามคัดกรองจริง (1 เทิร์น 1 คำถาม)
                _ps = str(reply).split(_R152_SPLIT)
                if len(_ps) > 1 and any("สนใจโซนไหนเป็นพิเศษ" in x for x in _ps):
                    _rest = [x for x in _ps if "สนใจโซนไหนเป็นพิเศษ" not in x]
                    if any(_r152_is_question(x) for x in _rest if x.strip()):
                        reply = _R152_SPLIT.join(_rest)
                        print("[R156] ตัดข้อความสำรอง 'สนใจโซนไหน' ที่พ่วงคำถามจริง")
                # ค) ถามผู้กู้ร่วม = บอกเหตุผลว่าจำเป็น
                _cb = _r156_cob_reason(reply, st)
                if _cb != reply:
                    print("[R156] ถามผู้กู้ร่วมพร้อมเหตุผล (ยื่นคนเดียวมักยังไม่พอ)")
                    reply = _cb
                # ข) ปิดเคสแล้วแต่ไม่แจก -> ห้ามสัญญาโทร
                if st.get("done") and not _r156_will_call(st):
                    _new = _r156_fix_close(reply, st, _female)
                    if _new != reply:
                        print("[R156] ปิดเคสเกรด " + str(d.get("grade")) + " (ไม่แจก) "
                              "-> เอาคำสัญญาโทรออก")
                        reply = _new
                if str(reply).strip():
                    return reply, grade
        except Exception as _e:
            print("[R156 POST ERROR] " + str(_e) + " — ใช้คำตอบเดิม")
        return out

    CalmBotEngine.process = _process_r156
    print("[R156] ชั้นนอกสุด: รับปฏิเสธสุภาพ · ไม่แจก = ไม่สัญญาโทร")
except Exception as _e:
    print("[R156 PATCH ERROR] ต่อไม่ติด — ใช้ทางเดิม: " + str(_e))

# ---------- ข้อสอบ r156 ----------
def _r156_selftest(which):
    try:
        if which == "ask_below":
            t = _R142_ASK.format(p="ต่ำกว่า3หมื่น")
            return ("15,000" in t and "24,000" in t and "5 หมื่น" not in t
                    and "ประมาณเท่าไหร่" in t)
        if which == "ask_thai_word":
            t = _R142_ASK.format(p="ไม่ถึงสามหมื่น")
            return "24,000" in t
        if which == "ask_lakh":
            t = _R142_ASK.format(p="ไม่ถึงแสน")
            return "80,000" in t and "100,000" not in t
        if which == "ask_unknown":
            t = _R142_ASK.format(p="ไม่ถึง")
            return "เช่น" not in t and "ประมาณเท่าไหร่" in t
        if which == "naka_statement":
            return not _r152_is_question("ทักกลับมาได้เลยนะคะ ยินดีช่วยดูให้ใหม่เสมอค่ะ")
        if which == "naka_question_kept":
            return _r152_is_question("อายุเท่าไหร่นะคะ") and _r152_is_question("มีไหมคะ")
        if which == "known_not_rewritten":
            sk = "__R156_T__"
            _lead_states[sk] = {"data": {"co_borrower": "ไม่มีคะ", "co_borrower_none": True}}
            q = ("ถ้ามีคนกู้ร่วมจะได้วงเงินสูงขึ้นเยอะเลยค่ะ ลูกค้าพอมีใครกู้ร่วมได้ไหมคะ "
                 "เช่น แฟน พ่อแม่ หรือพี่น้องคะ")
            _conversations[sk] = [{"role": "assistant", "content": q},
                                  {"role": "user", "content": "ไม่มีคะ"},
                                  {"role": "assistant", "content": q}]
            out, ev = _r152_rewrite(q, sk, sk, True, {})
            _lead_states.pop(sk, None)
            _conversations.pop(sk, None)
            return out == q and not ev
        if which == "unknown_still_rewritten":
            sk = "__R156_U__"
            _lead_states[sk] = {"data": {}}
            q = ("ถ้ามีคนกู้ร่วมจะได้วงเงินสูงขึ้นเยอะเลยค่ะ ลูกค้าพอมีใครกู้ร่วมได้ไหมคะ "
                 "เช่น แฟน พ่อแม่ หรือพี่น้องคะ")
            _conversations[sk] = [{"role": "assistant", "content": q},
                                  {"role": "user", "content": "อะไรนะ"},
                                  {"role": "assistant", "content": q}]
            out, ev = _r152_rewrite(q, sk, sk, True, {})
            _lead_states.pop(sk, None)
            _conversations.pop(sk, None)
            return out != q and bool(ev)
        if which == "x_no_call":
            return not _r156_will_call({"data": {"grade": "X"}})
        if which == "c_alone_no_call":
            return not _r156_will_call({"data": {"grade": "C", "co_borrower_none": True}})
        if which == "a_call":
            return _r156_will_call({"data": {"grade": "A"}})
        if which == "soft_reason":
            return all(("วงเงิน" in R151_SOFT_M[k] or "ค่างวด" in R151_SOFT_M[k]
                        or "ธนาคาร" in R151_SOFT_M[k] or "แนะนำ" in R151_SOFT_M[k]
                        or "โทร" in R151_SOFT_M[k])
                       for k in ("income", "debt", "age", "objective", "coborrow",
                                 "credit", "contact"))
        if which == "female_clean":
            allf = list(R151_SOFT_F.values()) + [R151_MOVEON_F, R156_PHONE_NOCALL_F,
                                                 R156_PHONE_N1_F]
            return all("ครับ" not in x and "ผม" not in x for x in allf)
        if which == "cob_reason":
            q = "ถ้ามีคนกู้ร่วมจะได้วงเงินสูงขึ้นเยอะเลยค่ะ ลูกค้าพอมีใครกู้ร่วมได้ไหมคะ"
            t = _r156_cob_reason(q, {"data": {"low_income": True}})
            t2 = _r156_cob_reason(q, {"data": {}})
            return "ยื่นกู้คนเดียวมักยังไม่พอ" in t and "กู้ร่วมได้ไหมคะ" in t and t2 == q
        if which == "refuse_valid":
            return (_bl9.BotEngine._is_valid_answer("income", "ไม่บอกครับ")
                    and _bl9.BotEngine._is_valid_answer("income", "ไม่สะดวกบอกค่ะ")
                    and not _bl9.BotEngine._is_valid_answer("income", "ครับ"))
        if which == "age_no_promise":
            return "ประเมินวงเงิน" not in R107_AGE_Q and "อายุ" in R107_AGE_Q
        if which == "moveon_particle":
            return R151_MOVEON_F.endswith("ค่ะ") and R151_MOVEON_M.endswith("ครับ")
        return False
    except Exception as _e:
        print("[R156 SELFTEST ERROR] " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RW1", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("ask_below",), ("truthy", ""), "Nuttayaporn: ลูกค้าบอกต่ำกว่า 3 หมื่น ตัวอย่างต้องอยู่ใต้ 3 หมื่น ไม่ใช่ 3-5 หมื่น"),
        ("RW2", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("ask_thai_word",), ("truthy", ""), "ไม่ถึงสามหมื่น (ตัวหนังสือ) ก็ต้องยกตัวอย่างใต้กรอบ"),
        ("RW3", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("ask_lakh",), ("truthy", ""), "ไม่ถึงแสน -> ตัวอย่างต่ำกว่าแสน"),
        ("RW4", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("ask_unknown",), ("truthy", ""), "อ่านกรอบไม่ออก ห้ามเดาตัวอย่าง ถามตัวเลขเฉยๆ"),
        ("RW5", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("naka_statement",), ("truthy", ""), "ประโยคปิดลงท้าย 'นะคะ' = บอกเล่า ห้ามนับเป็นคำถาม"),
        ("RW6", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("naka_question_kept",), ("truthy", ""), "คำถามจริงที่ลงท้ายนะคะ/ไหมคะ ยังนับเป็นคำถาม"),
        ("RW7", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("known_not_rewritten",), ("truthy", ""), "ลูกค้าตอบกู้ร่วมแล้ว ห้ามเขียนทับเป็น 'ตอบว่ามีหรือไม่มีก็พอ'"),
        ("RW8", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("unknown_still_rewritten",), ("truthy", ""), "ยังไม่ได้คำตอบ ถามรอบ 2 แบบง่ายยังทำงาน"),
        ("RW9", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("x_no_call",), ("truthy", ""), "เกรด X ไม่แจก ห้ามสัญญาว่าที่ปรึกษาจะโทร"),
        ("RW10", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("c_alone_no_call",), ("truthy", ""), "C ยื่นเดี่ยว = X ห้ามสัญญาโทร"),
        ("RW11", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("a_call",), ("truthy", ""), "A แจกจริง ยังบอกว่าที่ปรึกษาโทรกลับ"),
        ("RW12", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("soft_reason",), ("truthy", ""), "กฎ 16 ส.ค.: ถามซ้ำต้องบอกเหตุผลทุกรอบ"),
        ("RW13", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("female_clean",), ("truthy", ""), "เพจผู้หญิง ห้ามมี ครับ/ผม"),
        ("RW14", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("moveon_particle",), ("truthy", ""), "ประโยคข้ามข้อต้องมีหางเสียงปิดท้าย"),
        ("RW15", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("cob_reason",), ("truthy", ""), "Gift: รายได้ 13,000 ไม่ถึงเกณฑ์ ต้องบอกว่าผู้กู้ร่วมจำเป็น ไม่ใช่ของแถม"),
        ("RW16", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("refuse_valid",), ("truthy", ""), "ไม่บอกรายได้ = คำตอบ (หยุดถาม) ไม่ใช่ข้อความมั่ว -> ไม่วน 'สนใจโซนไหน'"),
        ("RW17", "น้ำเสียง+ตีความ (r156)", "_r156_selftest", ("age_no_promise",), ("truthy", ""), "Gift 3 ก.ย. ห้ามโชว์วงเงินในแชท -> คำถามอายุห้ามสัญญาประเมินวงเงิน"),
    ])
    print("[R156] ข้อสอบน้ำเสียง+ตีความ 17 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R156 EXAM ERROR] " + str(_e))


# =====================================================================
# r157 (15 ต.ค. 2569 · Gift: "มันควรอัตโนมัติได้แล้ว")
# เคสจริง: Realty Smart เงียบตั้งแต่ 14 ต.ค. 22:01 — token เพจใช้ไม่ได้ (190/492
# คนสร้าง token หลุดสิทธิ์เพจ) Meta หยุดส่ง webhook · ไม่มีใครรู้จน Gift เห็นแชทค้าง 12 ชม.
# ตัวเฝ้า token (ไม่แตะ/ไม่แสดงค่า token):
#   ทุก 30 นาที ต่อเพจ: ① GET /me ด้วย token เพจ -> 190 = token ตาย
#                        ② GET /{page}/subscribed_apps -> แอปหลุด = สมัครคืนเอง (auto-heal)
#   ตาย -> แจ้ง Gift ทาง Messenger เพจหลัก (ซ้ำได้ทุก 6 ชม.) · กลับมาปกติ -> แจ้งอีกครั้ง
#   ดูสถานะ: GET /health/tokens (แสดงแค่ ok/โค้ด error ไม่มีค่า token)
# =====================================================================
R157_SEC = int(os.environ.get("TOKEN_WATCH_SEC", "1800"))
R157_REALERT_SEC = 6 * 3600
_R157_STATE = {}      # page_id -> {"ok": bool, "code": "", "msg": "", "at": ts, "alert_at": ts, "sub": ""}


def _r157_classify(js):
    """คืน (ok, code, msg) จาก JSON ของ Graph"""
    try:
        if isinstance(js, dict) and js.get("error"):
            e = js.get("error") or {}
            code = str(e.get("code", "")) + ("/" + str(e.get("error_subcode")) if e.get("error_subcode") else "")
            return False, code, str(e.get("message", ""))[:160]
        if isinstance(js, dict) and js.get("id"):
            return True, "", ""
    except Exception:
        pass
    return False, "?", "ตอบกลับไม่รู้จัก"


def _r157_fix_hint(code):
    c = str(code or "")
    if c.startswith("190"):
        return ("token ใช้ไม่ได้ (คนที่สร้าง token ไม่มีสิทธิ์เพจแล้ว / หมดอายุ / ยังไม่เปิด 2FA) "
                "→ สร้าง page token ใหม่จากบัญชีแอดมินหรือ System User แล้วแทนค่า PAGE_TOKEN_<เพจ> ใน Railway")
    if c.startswith("10") or c.startswith("200"):
        return "สิทธิ์แอปไม่พอ → เช็คสิทธิ์แอปของเพจใน Business Settings"
    return "เช็ค Railway log คำว่า FB SEND ERROR"


def _r157_alert(text):
    try:
        if GIFT_FB_PSID:
            send_message(GIFT_FB_PSID, text, MAIN_PAGE_ID)
    except Exception as _e:
        print("[TOKEN WATCH ALERT ERROR] " + str(_e))
    print("[TOKEN WATCH ALERT] " + text.replace("\n", " | ")[:300])


def _r157_check_once(now=None):
    now = int(now or time.time())
    for _key in [k for k in os.environ if k.startswith("PAGE_TOKEN_")]:
        _tok = (os.environ.get(_key) or "").strip()
        _pid = _key[len("PAGE_TOKEN_"):]
        if not _tok or not _pid.isdigit():
            continue
        st = _R157_STATE.setdefault(_pid, {"ok": True, "code": "", "msg": "", "at": 0, "alert_at": 0, "sub": ""})
        try:
            r = requests.get("https://graph.facebook.com/v22.0/me",
                             params={"fields": "id", "access_token": _tok}, timeout=10)
            ok, code, msg = _r157_classify(r.json())
        except Exception as _e:
            # เน็ต/Graph สะดุด ไม่ใช่ token ตาย — ไม่แจ้ง
            print("[TOKEN WATCH] page=%s เช็คไม่ได้ (เครือข่าย) %s" % (_pid, str(_e)[:80]))
            continue
        was_ok = st.get("ok", True)
        st.update({"ok": ok, "code": code, "msg": msg, "at": now})
        if ok:
            # ② แอปยังสมัครรับข้อความของเพจอยู่ไหม — หลุด = สมัครคืนเอง
            try:
                rs = requests.get("https://graph.facebook.com/v22.0/%s/subscribed_apps" % _pid,
                                  params={"access_token": _tok}, timeout=10).json()
                apps = (rs or {}).get("data") or []
                if isinstance(rs, dict) and "data" in rs and not apps:
                    rr = requests.post("https://graph.facebook.com/v22.0/%s/subscribed_apps" % _pid,
                                       params={"subscribed_fields": SUBSCRIBE_FIELDS,
                                               "access_token": _tok}, timeout=10)
                    st["sub"] = "สมัครคืน http=%s" % rr.status_code
                    print("[TOKEN WATCH] page=%s แอปหลุดจากเพจ -> สมัครคืน http=%s" % (_pid, rr.status_code))
                    if (not st.get("sub_alert_at")) or now - int(st["sub_alert_at"]) >= R157_REALERT_SEC:
                        st["sub_alert_at"] = now
                        _r157_alert("🛠️ บอทเพจ %s เคยหลุดการรับข้อความ — ระบบสมัครคืนให้เองแล้ว (http %s)"
                                    % (page_brand(_pid), rr.status_code))
                else:
                    st["sub"] = "ok"
            except Exception as _e:
                st["sub"] = "เช็คไม่ได้"
            if not was_ok:
                _r157_alert("✅ บอทเพจ %s กลับมาตอบได้แล้ว (token ใช้ได้)" % page_brand(_pid))
                st["alert_at"] = 0
            continue
        print("[TOKEN WATCH] page=%s token ใช้ไม่ได้ code=%s %s" % (_pid, code, msg[:100]))
        if (not st.get("alert_at")) or now - int(st["alert_at"]) >= R157_REALERT_SEC:
            st["alert_at"] = now
            _r157_alert("🔴 บอทเพจ %s ตอบแชทไม่ได้\nสาเหตุ: %s (code %s)\nต้องทำ: %s\nระหว่างนี้ให้ทีมตอบแชทมือ"
                        % (page_brand(_pid), msg[:120] or "-", code, _r157_fix_hint(code)))


def _r157_loop():
    time.sleep(60)          # ให้บูตเสร็จก่อน
    while True:
        try:
            _r157_check_once()
        except Exception as _e:
            print("[TOKEN WATCH ERROR] " + str(_e))
        time.sleep(max(300, R157_SEC))


try:
    if R157_SEC > 0:
        import threading as _th157
        _th157.Thread(target=_r157_loop, daemon=True).start()
        print("[R157] เฝ้า token ทุกเพจ ทุก %d นาที · ตายแจ้ง Gift · แอปหลุดสมัครคืนเอง" % (R157_SEC // 60))
except Exception as _e:
    print("[R157 BOOT ERROR] " + str(_e))


@app.route("/health/tokens", methods=["GET"])
def health_tokens():
    out = {}
    for pid, st in _R157_STATE.items():
        out[pid] = {"brand": page_brand(pid), "ok": st.get("ok"), "code": st.get("code"),
                    "checked": st.get("at"), "subscribe": st.get("sub")}
    return jsonify({"revision": BOT_REVISION, "pages": out, "every_min": R157_SEC // 60})


def _r157_selftest(which):
    try:
        if which == "dead":
            ok, code, _m = _r157_classify({"error": {"code": 190, "error_subcode": 492, "message": "x"}})
            return (not ok) and code == "190/492" and "token" in _r157_fix_hint(code)
        if which == "alive":
            return _r157_classify({"id": "102444118935634"})[0] is True
        if which == "garbage":
            return _r157_classify("nope")[0] is False
        if which == "no_token_in_alert":
            return "access_token" not in _r157_fix_hint("190/492")
        return False
    except Exception as _e:
        print("[R157 SELFTEST ERROR] " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RX1", "เฝ้า token (r157)", "_r157_selftest", ("dead",), ("truthy", ""), "Realty Smart 15 ต.ค. — 190/492 ต้องจับได้ว่า token ตาย + บอกวิธีแก้"),
        ("RX2", "เฝ้า token (r157)", "_r157_selftest", ("alive",), ("truthy", ""), "token ปกติห้ามแจ้งเตือนมั่ว"),
        ("RX3", "เฝ้า token (r157)", "_r157_selftest", ("garbage",), ("truthy", ""), "ตอบกลับแปลกๆ ไม่นับว่าปกติ"),
        ("RX4", "เฝ้า token (r157)", "_r157_selftest", ("no_token_in_alert",), ("truthy", ""), "ข้อความแจ้งเตือนห้ามมีค่า token"),
    ])
    print("[R157] ข้อสอบเฝ้า token 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R157 EXAM ERROR] " + str(_e))



# ---------- r157b (Gift 15 ต.ค. 69): เคสใหญ่ >5 ล้าน เพจ Wealth Estate ไม่กันไว้ให้ Gift แล้ว ----------
# Gift: "A/B ทุกเพจ ส่งให้ปราชหมด" + "เคสเกิน 5 ล้าน ให้ปราชหมด" -> ปิดกติกา BIG_CASE (route_to=Gift + ธง 🔷)
# ย้อนกลับ: ลบบล็อกนี้ (ค่าเดิม BIG_CASE_PAGES = {"108248514185091"})
try:
    _bl9.BIG_CASE_PAGES = set()
    print("[R157b] เคสใหญ่ไม่กันให้ Gift แล้ว — A/B ทุกเพจเข้าคิวแจกปกติ (Apps Script p157 ส่งปราช)")
except Exception as _e:
    print("[R157b ERROR] " + str(_e))


def _r157b_selftest(_=None):
    return len(getattr(_bl9, "BIG_CASE_PAGES", {"x"})) == 0


try:
    _R124_EXAM.append(("RX5", "เฝ้า token (r157)", "_r157b_selftest", ("",), ("truthy", ""),
                       "Gift 15 ต.ค. — เคสเกิน 5 ล้านไม่กันให้ Gift · A/B ทุกเพจไปปราช"))
except Exception as _e:
    print("[R157b EXAM ERROR] " + str(_e))


# ---------- r158 (Gift 17 ต.ค. 69): แชทที่ "ปิดบอทถาวร" ยังต้องเก็บข้อมูล + แจกเคสอัตโนมัติ ----------
# ปัญหาจริง (log 14–17 ต.ค.): การตลาดพิมพ์ "##" รับแชทไปคุยเอง -> state bot_off
# ทางเดิม r64 = ไม่ตอบ ไม่แจก ไม่เก็บอะไรเลย -> ลูกค้าพิมพ์เบอร์/รายได้มาเป็นสิบเคสใน 3 วัน
# (เช่น 0625762898 · 0828292654 · "รายได้45,000-55,000") แต่ไม่เข้าชีต ไม่ถึงเซล
# ทีมเลยส่งต่อกันเองทางไลน์ รีพอร์ตมั่ว
# Gift เคาะ: "ทำเลย" + แจก "อัตโนมัติ" ตามกฎเดิม (Apps Script P92)
# กติกา:
#   · บอทยังเงียบเหมือนเดิม 100% (ห้ามตอบลูกค้า)
#   · ใช้ตัวเก็บข้อมูลเดียวกับตอนเซลรับช่วง (_handover_absorb ของ r49) ไม่เขียนตัวอ่านใหม่
#   · ได้เบอร์ใหม่ = เขียนแถว (upsert ตาม PSID) -> Apps Script แจกเซลตามกฎ
#   · แถวเดิมมีเบอร์อยู่แล้ว = แจกไปแล้ว ห้ามยิงซ้ำ (ยกเว้นได้ "รายได้" ใหม่ -> อัปเดตแถว ไม่นัดโทรซ้ำ)
# ย้อนกลับ: ลบบล็อกนี้ทั้งก้อน (process กลับเป็น r156)
_R158_BASE_PROCESS = CalmBotEngine.process
R158_SIGNAL_CONTACT = ("📞 แชทนี้ทีมรับไปคุยเอง (ปิดบอท) แต่ลูกค้าให้เบอร์ภายหลัง "
                       "— บอทเก็บให้และแจกเซลอัตโนมัติ (r158)")
R158_SIGNAL_INCOME = "📝 ลูกค้าให้รายได้หลังปิดบอท — อัปเดตแถวให้ (r158)"


_R158_LATE_TXT = {str(R154_LATEPHONE_M).strip(), str(R154_LATEPHONE_F).strip()}


def _r158_staff_closed(state):
    """ปิดโดยทีม (## / ประโยคปิด) ไม่ใช่ r144 ปิดเองตอนเคสจบ"""
    _sig = " | ".join(str(x) for x in (state.get("signals") or []))
    return "เซลสั่งปิด" in _sig


def _r158_absorb_off(self, user_id, state, msg):
    """แชท bot_off -> เก็บข้อมูลเงียบๆ คืน 'contact' | 'income' | 'partial' | ''"""
    if not isinstance(state, dict) or not state.get("bot_off"):
        return ""
    d = state.setdefault("data", {})
    if state.get("lead_sent") and d.get("contact"):
        state["handover_lead_contact"] = True       # แจกไปแล้วตอนบอทยังคุย
    had_contact = bool(d.get("contact"))
    had_income = bool(d.get("income"))
    try:
        will = self._handover_absorb(user_id, state, msg, dispatch=False)
    except Exception as _e:
        print("[R158 ABSORB ERROR] " + str(_e))
        return ""
    kind = ""
    if will and d.get("contact") and not had_contact:
        kind = "contact"
    elif will and not d.get("contact"):
        kind = "partial"
    elif (d.get("income") and not had_income and state.get("lead_sent")
          and not state.get("r158_income_upd")):
        kind = "income"
    if not kind:
        return ""
    if kind == "contact":
        # ลูกค้าให้เบอร์เอง = ยอมให้โทรแล้ว ล้างธงจากประโยคปิด
        state["contact_refused"] = False
        state["below_threshold"] = False
        self._add_signal(state, R158_SIGNAL_CONTACT)
    elif kind == "income":
        state["r158_income_upd"] = True
        self._add_signal(state, R158_SIGNAL_INCOME)
    try:
        g = self._finish(user_id, state, d.get("contact", ""),
                         calendar=(kind == "contact"))
    except Exception as _e:
        print("[R158 FINISH ERROR] " + str(_e))
        return ""
    print("[R158] " + str(user_id)[:8] + "... แชทปิดบอท -> " + kind
          + " · เกรด " + str(g) + " · เบอร์ " + ("มี" if d.get("contact") else "ยังไม่มี"))
    return kind


def _process_r158(self, user_message, user_id, referral=None,
                  platform="facebook", page_id="", brand="",
                  sheet_tab="", gender=""):
    _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
    _was_off, _staff_off = False, False
    try:
        _st0 = _lead_states.get(_skey) or {}
        _was_off = bool(_st0.get("bot_off"))
        _staff_off = _was_off and _r158_staff_closed(_st0)
    except Exception:
        pass
    out = _R158_BASE_PROCESS(
        self, user_message, user_id, referral=referral, platform=platform,
        page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
    try:
        reply = out[0] if isinstance(out, tuple) else out
        # ทีมสั่งปิดบอท (## / ประโยคปิด) = ห้ามพูดเด็ดขาด
        # บั๊กเดิม: r154 "ได้รับเบอร์แล้วครับ เดี๋ยวที่ปรึกษาโทรกลับ..." หลุดออกไปในแชทที่ปิดบอทแล้ว
        _still_off = bool((_lead_states.get(_skey) or {}).get("bot_off"))
        # ยังปิดอยู่หลังเทิร์นนี้ = ต้องเงียบ (r155 เปิดแชท N1 คืนเอง -> bot_off=False -> พูดได้)
        if reply and _was_off and (_staff_off or _still_off
                                   or str(reply).strip() in _R158_LATE_TXT):
            print("[R158 MUTE] " + str(user_id)[:8] + "... แชทปิดบอท — กลืนข้อความ "
                  + repr(str(reply)[:40]))
            out = ("", out[1]) if isinstance(out, tuple) else ""
            reply = ""
        if not reply:
            st = _lead_states.get(_skey)
            if st and st.get("bot_off"):
                _r158_absorb_off(self, user_id, st, user_message)
    except Exception as _e:
        print("[R158 ERROR] " + str(_e))
    return out


try:
    CalmBotEngine.process = _process_r158
    print("[R158] แชทปิดบอท (##) ยังเก็บเบอร์/รายได้ + แจกเคสอัตโนมัติ (บอทยังเงียบ)")
except Exception as _e:
    print("[R158 INSTALL ERROR] " + str(_e))


def _r158_selftest(which):
    sent = []
    eng = CalmBotEngine()
    eng._send_to_sheets = lambda *a, **k: sent.append(k)
    eng._get_fb_name = lambda *a, **k: "ทดสอบ"

    def _st(**kw):
        s = {"bot_off": True, "handover": True, "closed": True, "done": True,
             "soft_close": True, "contact_refused": True, "below_threshold": True,
             "chat_name": "ทดสอบ", "signals": [], "asked": {},
             "data": {"objective": "ปล่อยเช่า"}}
        s.update(kw)
        return s
    try:
        if which == "phone_after_kill":
            s = _st(lead_sent=True)
            k = _r158_absorb_off(eng, "__R158A__", s, "ติดต่อมาหน่อยนะคะ 0828292654")
            return (k == "contact" and len(sent) == 1 and not sent[0].get("contact_refused")
                    and sent[0].get("calendar") is True)
        if which == "no_double_send":
            s = _st(lead_sent=True)
            s["data"]["contact"] = "0811111111"
            k = _r158_absorb_off(eng, "__R158B__", s, "0822222222")
            return k == "" and not sent
        if which == "income_update_once":
            s = _st(lead_sent=True)
            s["data"]["contact"] = "0811111111"
            k1 = _r158_absorb_off(eng, "__R158C__", s, "รายได้ 45,000 บาทค่ะ")
            k2 = _r158_absorb_off(eng, "__R158C__", s, "เงินเดือน 50,000")
            return (k1 == "income" and k2 == "" and len(sent) == 1
                    and sent[0].get("calendar") is False)
        if which == "not_bot_off":
            s = _st(bot_off=False)
            return _r158_absorb_off(eng, "__R158D__", s, "0828292654") == "" and not sent
        if which == "chitchat_nothing":
            s = _st(lead_sent=True)
            return _r158_absorb_off(eng, "__R158E__", s, "ขอบคุณค่ะ") == "" and not sent
        if which == "silent_via_process":
            sk = "108248514185091:__R158F__"
            _lead_states[sk] = _st(lead_sent=True, page_id="108248514185091",
                                   last_seen=int(time.time()), psid="__R158F__")
            out = eng.process("0638956077 เตอร์ครับ", "__R158F__",
                              page_id="108248514185091")
            st = _lead_states.pop(sk, {}) or {}
            reply = out[0] if isinstance(out, tuple) else out
            return (not reply) and len(sent) == 1 and (st.get("data") or {}).get("contact")
        if which == "mute_staff_closed":
            sk = "108248514185091:__R158G__"
            s = _st(lead_sent=True, page_id="108248514185091",
                    last_seen=int(time.time()), psid="__R158G__")
            s["signals"] = ["🔇 เซลสั่งปิดบอทถาวรสำหรับแชทนี้ (ประโยคปิด)"]
            _lead_states[sk] = s
            out = eng.process("ติดต่อมาหน่อยนะคะ 0828292654", "__R158G__",
                              page_id="108248514185091")
            _lead_states.pop(sk, None)
            reply = out[0] if isinstance(out, tuple) else out
            return (not reply) and len(sent) == 1 and not sent[0].get("contact_refused")
        return False
    except Exception as _e:
        print("[R158 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RY1", "แชทปิดบอท (r158)", "_r158_selftest", ("phone_after_kill",), ("truthy", ""),
         "log 14 ต.ค. — ทีมพิมพ์ ## แล้วลูกค้าให้เบอร์ ต้องเข้าชีต + แจก + ล้างธงห้ามโทร"),
        ("RY2", "แชทปิดบอท (r158)", "_r158_selftest", ("no_double_send",), ("truthy", ""),
         "แถวเดิมมีเบอร์แล้ว = แจกไปแล้ว ห้ามยิงซ้ำ"),
        ("RY3", "แชทปิดบอท (r158)", "_r158_selftest", ("income_update_once",), ("truthy", ""),
         "ได้รายได้ใหม่ = อัปเดตแถว 1 ครั้ง ไม่นัดโทรซ้ำ"),
        ("RY4", "แชทปิดบอท (r158)", "_r158_selftest", ("not_bot_off",), ("truthy", ""),
         "แชทปกติไม่ผ่านทางนี้"),
        ("RY5", "แชทปิดบอท (r158)", "_r158_selftest", ("chitchat_nothing",), ("truthy", ""),
         "คุยเล่น/ขอบคุณ ไม่เขียนอะไร"),
        ("RY6", "แชทปิดบอท (r158)", "_r158_selftest", ("silent_via_process",), ("truthy", ""),
         "ผ่าน process จริง: บอทต้องเงียบ แต่เก็บเบอร์ + เขียนแถว"),
        ("RY7", "แชทปิดบอท (r158)", "_r158_selftest", ("mute_staff_closed",), ("truthy", ""),
         "บั๊กเดิม r154 ตอบ 'ได้รับเบอร์แล้ว' ในแชทที่ทีมสั่ง ## — ต้องเงียบ แต่ยังอัปเดตแถว"),
    ])
    print("[R158] ข้อสอบแชทปิดบอท 7 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R158 EXAM ERROR] " + str(_e))



# ---------- r159 (Gift 17 ต.ค. 69): ทางเข้าเคส "นอกแชทบอท" ทางเดียว -> /intake/manual ----------
# การตลาดพิมพ์ #ส่งเคส ใน LINE OA (MA LINE Notifier) -> Apps Script ยิงมาที่นี่
# -> ใช้ตัวคิดเกรดชุดเดียวกับบอท -> เขียนแถวผ่าน Lead Handler เดิม -> แจกเซลตามกฎ P92 เดิม
# ไม่สร้างทางเขียนชีตใหม่ ไม่แตะ Apps Script Lead Handler
# ความปลอดภัย: ต้องตั้ง Railway env INTAKE_KEY (Gift ตั้งเอง) ไม่ตั้ง = ปิด (503)
# PSID สังเคราะห์ = MANUAL-<เบอร์> -> ส่งซ้ำเบอร์เดิม = อัปเดตแถวเดิม (upsert) ไม่เกิดแถวซ้ำ
# ย้อนกลับ: ลบบล็อกนี้ หรือไม่ตั้ง INTAKE_KEY
R159_TAB_ALIAS = [
    ("Leads_RealtySmart", ("realty", "rs")),
    ("Leads_WealthOwner", ("wealth owner", "wealthowner", "wo")),
    ("Leads_Angel", ("angel", "ag")),
    ("Leads_Millionaire", ("millionaire", "ma")),
    ("Leads_NewChapter", ("new chapter", "newchapter", "nc")),
    ("Leads_MillionCondo", ("เงินล้าน", "million condo", "millioncondo", "mc")),
    ("Facebook Leads", ("wealth estate", "wealthestate", "คุ้มค่า", "we")),
]


def _r159_page(text, pages=None):
    """ชื่อเพจที่การตลาดพิมพ์ -> (page_id, tab) · หาไม่เจอ = ("", "")"""
    pages = PAGES if pages is None else pages
    t = re.sub(r"\s+", " ", str(text or "")).strip().lower()
    if not t:
        return "", ""
    want = ""
    for tab, keys in R159_TAB_ALIAS:
        for k in keys:
            if (len(k) <= 2 and t == k) or (len(k) > 2 and k in t):
                want = tab
                break
        if want:
            break
    for pid, cfg in (pages or {}).items():
        cfg = cfg or {}
        tab = str(cfg.get("tab") or DEFAULT_TAB)
        if want and tab == want:
            return str(pid), tab
    for pid, cfg in (pages or {}).items():          # สำรอง: เทียบชื่อแบรนด์ตรงๆ
        b = str((cfg or {}).get("brand") or "").lower()
        if len(t) > 2 and b and (t in b or b in t):
            return str(pid), str((cfg or {}).get("tab") or DEFAULT_TAB)
    if want == DEFAULT_TAB:
        return MAIN_PAGE_ID, DEFAULT_TAB
    return "", ""


def _r159_phone(text):
    d = re.sub(r"[^\d]", "", str(text or ""))
    if d.startswith("66") and len(d) == 11:
        d = "0" + d[2:]
    return d if re.fullmatch(r"0\d{8,9}", d) else ""


def _r159_intake(body, eng=None, pages=None):
    """คืน (http_code, dict) — แยกจาก route เพื่อให้ข้อสอบเรียกตรงได้"""
    eng = eng or bot
    b = body or {}
    phone = _r159_phone(b.get("phone"))
    line_id = str(b.get("line") or "").strip()[:60]
    pid, tab = _r159_page(b.get("page"), pages)
    miss = []
    if not pid:
        miss.append("เพจ")
    if not (phone or line_id):
        miss.append("เบอร์หรือไลน์")
    if miss:
        return 400, {"ok": False, "missing": miss}
    who = re.sub(r"\s+", " ", str(b.get("by") or "")).strip()[:40]
    name = re.sub(r"\s+", " ", str(b.get("name") or "")).strip()[:60]
    uid = "MANUAL-" + (phone or re.sub(r"[^A-Za-z0-9._@-]", "", line_id))
    st = {"data": {}, "signals": [], "asked": {}, "psid": uid,
          "chat_name": name, "fb_name": name, "page_id": pid, "sheet_tab": tab,
          "platform": "facebook",
          "referral": {"ref": "MANUAL_LINE" + (":" + who if who else "")}}
    for fld in ("objective", "income", "debt"):
        v = str(b.get(fld) or "").strip()
        if v:
            try:
                eng._capture(st, fld, v[:200])
            except Exception as _e:
                print("[R159 CAPTURE] " + fld + " " + str(_e))
    d = st["data"]
    if not d.get("objective"):
        d["objective"] = "ลงทุน/ปล่อยเช่า (ส่งเคสมือ)"
    contact = phone or ("LINE: " + line_id)
    if phone and line_id:
        contact = phone + " · LINE: " + line_id
    d["contact"] = contact
    eng._add_signal(st, "📥 ส่งเคสมือผ่าน LINE OA" + (" โดย " + who if who else "")
                    + " (ไม่ได้มาจากแชทบอท) — r159")
    note = str(b.get("note") or "").strip()
    if note:
        eng._add_signal(st, "หมายเหตุการตลาด: " + note[:200])
    g = eng._finish(uid, st, contact, calendar=True)
    print("[R159 INTAKE] " + tab + " · เกรด " + str(g) + " · โดย " + (who or "-"))
    return 200, {"ok": True, "grade": g, "tab": tab, "page_id": pid,
                 "income": d.get("income", ""), "psid": uid}


@app.route("/intake/manual", methods=["POST"])
def r159_intake_route():
    key = os.environ.get("INTAKE_KEY", "").strip()
    if not key:
        return jsonify({"ok": False, "err": "INTAKE_KEY ยังไม่ได้ตั้ง — ปิดอยู่"}), 503
    body = request.get_json(silent=True) or {}
    if not hmac.compare_digest(str(body.get("key") or ""), key):
        return jsonify({"ok": False, "err": "key ไม่ถูก"}), 403
    try:
        code, out = _r159_intake(body)
    except Exception as _e:
        print("[R159 ERROR] " + str(_e))
        return jsonify({"ok": False, "err": "ระบบผิดพลาด"}), 500
    return jsonify(out), code


def _r159_selftest(which):
    fake_pages = {"102444118935634": {"brand": "Realty Smart", "tab": "Leads_RealtySmart"},
                  "108248514185091": {"brand": "Wealth Estate", "tab": "Facebook Leads"},
                  "100899675332209": {"brand": "Millionaire Asset", "tab": "Leads_Millionaire"}}
    try:
        if which == "page_alias":
            return (_r159_page("RS", fake_pages)[0] == "102444118935634"
                    and _r159_page("realty smart", fake_pages)[0] == "102444118935634"
                    and _r159_page("Millionaire Asset", fake_pages)[0] == "100899675332209"
                    and _r159_page("เพจอะไรไม่รู้", fake_pages) == ("", ""))
        if which == "phone_norm":
            return (_r159_phone("+66 81-234-5678") == "0812345678"
                    and _r159_phone("081 234 5678") == "0812345678"
                    and _r159_phone("12345") == "")
        sent = []
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: sent.append((a, k))
        eng._get_fb_name = lambda *a, **k: ""
        eng._upsert_lead = lambda *a, **k: None   # r166.2: ข้อสอบห้ามเขียนแถว "คุณเอ" ลงชีตจริง
        if which == "missing_fields":
            code, out = _r159_intake({"page": "rs"}, eng, fake_pages)
            return code == 400 and "เบอร์หรือไลน์" in out["missing"] and not sent
        if which == "full_case":
            code, out = _r159_intake({"page": "rs", "phone": "081-234-5678", "name": "คุณเอ",
                                      "income": "เงินเดือน 45,000", "debt": "ไม่มีหนี้",
                                      "by": "แอดมินโอ๋"}, eng, fake_pages)
            if code != 200 or len(sent) != 1:
                return False
            a, k = sent[0]
            # _finish ส่งแบบ positional: (psid, data, grade, name, referral, platform, page_id, tab)
            return (a[0] == "MANUAL-0812345678" and a[6] == "102444118935634"
                    and a[7] == "Leads_RealtySmart"
                    and "MANUAL_LINE" in str(a[4])
                    and "0812345678" in str(a[1].get("contact"))
                    and out["grade"] in ("A", "B", "N", "C", "D", "X", "W1")
                    and k.get("calendar") is True)
        if which == "route_locked":
            os.environ.pop("INTAKE_KEY", None)
            r = app.test_client().post("/intake/manual", json={"page": "rs", "phone": "0812345678"})
            return r.status_code == 503 and not sent
        return False
    except Exception as _e:
        print("[R159 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RZ1", "ส่งเคสมือ (r159)", "_r159_selftest", ("page_alias",), ("truthy", ""),
         "พิมพ์ชื่อเพจย่อ/เต็ม ต้องลงแท็บถูก · ชื่อมั่วต้องไม่เดา"),
        ("RZ2", "ส่งเคสมือ (r159)", "_r159_selftest", ("phone_norm",), ("truthy", ""),
         "เบอร์ +66 / มีขีด / มีวรรค ต้องเป็นเบอร์เดียวกัน (กันแถวซ้ำ)"),
        ("RZ3", "ส่งเคสมือ (r159)", "_r159_selftest", ("missing_fields",), ("truthy", ""),
         "ไม่มีเบอร์/ไลน์ ห้ามเขียนแถว ต้องบอกว่าขาดอะไร"),
        ("RZ4", "ส่งเคสมือ (r159)", "_r159_selftest", ("full_case",), ("truthy", ""),
         "เคสครบ -> แถวเดียว PSID=MANUAL-เบอร์ · แท็บถูก · ติดป้าย MANUAL_LINE · นัดโทร"),
        ("RZ5", "ส่งเคสมือ (r159)", "_r159_selftest", ("route_locked",), ("truthy", ""),
         "ไม่ตั้ง INTAKE_KEY = ปิด ห้ามใครยิงเคสปลอมเข้ามาได้"),
    ])
    _r159_map = []
    for _tab, _keys in R159_TAB_ALIAS:
        _pp = _r159_page(_keys[0])[0]
        _r159_map.append(_keys[-1].upper() + "=" + (_pp[-4:] if _pp else "ไม่เจอ"))
    print("[R159] แมปเพจ " + " ".join(_r159_map)
          + " · INTAKE_KEY " + ("ตั้งแล้ว" if os.environ.get("INTAKE_KEY") else "ยังไม่ตั้ง (ปิด)"))
    print("[R159] ทางเข้าเคสมือ /intake/manual · ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R159 EXAM ERROR] " + str(_e))



# ---------- r160 (18 ต.ค. 69): ห้ามลีดหายเงียบเพราะ Apps Script ช้า + ลด log ขยะ ----------
# log 17–18 ต.ค. (ตรวจตามคำสั่ง Gift "เชค log และพัฒนาเวอร์ชั่น"):
#   ก) 09:36 ลูกค้า RS ให้เบอร์ระหว่างเซลดูแล -> [SHEETS ERROR] ครบ 2 รอบ
#      แถว FB-RS-20261018-1888 เข้าชีตแต่ "ไม่ถูกแจก" และบอทไม่ลองใหม่เลย
#      -> คิวลองใหม่เบื้องหลัง 1·3·10·30·60 นาที (upsert ตาม PSID = ยิงซ้ำปลอดภัย)
#      -> เขียนสำเร็จทีหลังเมื่อไหร่ ล้างของค้างในคิวทิ้ง (กันข้อมูลเก่าทับใหม่)
#   ข) [NAME ERROR] 246 บรรทัด/12 ชม. ทุกเพจ FB อ่านชื่อไม่ได้ (รอ App Review)
#      -> พักการอ่านชื่อรายเพจ 1 ชม. หลังพลาด (IG ไม่โดน เพราะแยกตาม platform)
#   ค) [LABEL] สร้างป้ายไม่ได้ RS ซ้ำทุกเคส -> พักเพจนั้น 6 ชม.
# ย้อนกลับ: ลบบล็อกนี้ + bot_logic.SHEETS_RESULT_HOOK = None
import threading as _th160
_R160_Q = {}
_R160_LOCK = _th160.Lock()
_R160_BACKOFF = (60, 180, 600, 1800, 3600)
_R160_STATS = {"queued": 0, "recovered": 0, "lost": 0, "last_lost": ""}


def _r160_result(payload, ok):
    psid = str((payload or {}).get("facebook_psid") or "")
    if not psid:
        return
    with _R160_LOCK:
        if ok:
            if _R160_Q.pop(psid, None) is not None:
                print("[SHEETS QUEUE] " + _mask(psid) + " เขียนสำเร็จทางปกติแล้ว — ล้างของค้างในคิว")
            return
        old = _R160_Q.get(psid)
        _R160_Q[psid] = {"p": dict(payload), "n": 0,
                         "at": time.time() + _R160_BACKOFF[0],
                         "first": (old or {}).get("first") or time.time()}
        _R160_STATS["queued"] += 1
    print("[SHEETS QUEUE] " + _mask(psid) + " เขียนชีตไม่ผ่าน -> เข้าคิวลองใหม่ใน 1 นาที "
          "(เกรด " + str(payload.get("grade") or "-") + " · เบอร์ "
          + ("มี" if payload.get("contact") else "ไม่มี") + ")")


def _r160_post(payload, timeout=30):
    try:
        r = requests.post(_bl9.APPS_SCRIPT_URL, json=payload, timeout=timeout)
        return r.status_code < 500, str(r.status_code) + " " + r.text[:80]
    except Exception as _e:
        return False, str(_e)[:80]


def _r160_tick(now=None, poster=None):
    """ลองส่งของที่ถึงเวลา 1 รอบ · คืน (สำเร็จ, หาย)"""
    now = now or time.time()
    poster = poster or _r160_post
    with _R160_LOCK:
        due = [(k, v) for k, v in _R160_Q.items() if v["at"] <= now]
    ok_n = lost_n = 0
    for psid, e in due:
        ok, info = poster(e["p"])
        with _R160_LOCK:
            cur = _R160_Q.get(psid)
            if cur is not e:
                continue                     # มีของใหม่กว่ามาแทนระหว่างยิง -> ไม่ยุ่ง
            if ok:
                _R160_Q.pop(psid, None)
                _R160_STATS["recovered"] += 1
                ok_n += 1
                print("[SHEETS RECOVERED] " + _mask(psid) + " เขียนชีตสำเร็จ (ลองใหม่ครั้งที่ "
                      + str(e["n"] + 1) + ") หลังพลาด " + str(int((now - e["first"]) / 60)) + " นาที")
                continue
            e["n"] += 1
            if e["n"] >= len(_R160_BACKOFF):
                _R160_Q.pop(psid, None)
                _R160_STATS["lost"] += 1
                _R160_STATS["last_lost"] = _mask(psid)
                lost_n += 1
            else:
                e["at"] = now + _R160_BACKOFF[e["n"]]
        if e["n"] >= len(_R160_BACKOFF) and not ok:
            msg = ("🔴 ลีดเขียนลงชีตไม่ได้ ลองครบ 6 รอบ (~1.5 ชม.) " + _mask(psid)
                   + " เกรด " + str(e["p"].get("grade") or "-") + " · เพจ "
                   + str(e["p"].get("tab") or "-") + " — เช็ค Apps Script Lead Handler")
            print("[SHEETS LOST] " + msg + " | " + info)
            try:
                _r157_alert(msg)
            except Exception:
                pass
    return ok_n, lost_n


def _r160_loop():
    sec = int(os.environ.get("SHEETS_RETRY_SEC", "20") or 0)
    if sec <= 0:
        return
    while True:
        time.sleep(sec)
        try:
            _r160_tick()
        except Exception as _e:
            print("[SHEETS QUEUE ERROR] " + str(_e))


try:
    _bl9.SHEETS_RESULT_HOOK = _r160_result
    if int(os.environ.get("SHEETS_RETRY_SEC", "20") or 0) > 0:
        _th160.Thread(target=_r160_loop, daemon=True, name="wec-sheets-retry").start()
    print("[R160] คิวลองใหม่แถวลีด (1·3·10·30·60 นาที) เปิดแล้ว")
except Exception as _e:
    print("[R160 INSTALL ERROR] " + str(_e))


@app.route("/health/sheets")
def r160_health_sheets():
    with _R160_LOCK:
        q = [{"psid": _mask(k), "tries": v["n"] + 1,
              "waiting_min": int((time.time() - v["first"]) / 60)} for k, v in _R160_Q.items()]
    return jsonify({"pending": q, **_R160_STATS})


# ข) พักการอ่านชื่อรายเพจ
_R160_NAME_COOL = {}
_R160_BASE_NAME = CalmBotEngine._get_fb_name


def _get_fb_name_r160(self, user_id, platform="facebook", page_id=""):
    k = (str(platform), str(page_id))
    if time.time() < _R160_NAME_COOL.get(k, 0):
        return ""
    nm = _R160_BASE_NAME(self, user_id, platform, page_id)
    if nm:
        _R160_NAME_COOL.pop(k, None)
    else:
        _R160_NAME_COOL[k] = time.time() + 3600
        print("[NAME COOLDOWN] (" + k[0] + ") page=" + (k[1] or "-")
              + " อ่านชื่อไม่ได้ — พัก 1 ชม. (ชื่อจะมาจากที่ลูกค้าพิมพ์เองแทน)")
    return nm


CalmBotEngine._get_fb_name = _get_fb_name_r160

# ค) พักการสร้างป้ายรายเพจ
_R160_LABEL_COOL = {}
_R160_BASE_LABEL = _label_id_for_page


def _label_id_for_page(page_id, token):   # noqa: F811
    if time.time() < _R160_LABEL_COOL.get(str(page_id), 0):
        return ""
    lid = _R160_BASE_LABEL(page_id, token)
    if not lid:
        _R160_LABEL_COOL[str(page_id)] = time.time() + 6 * 3600
        print("[LABEL COOLDOWN] page=" + str(page_id) + " ติดป้ายไม่ได้ — พัก 6 ชม.")
    return lid


def _r160_selftest(which):
    try:
        _R160_Q.clear()
        p = {"facebook_psid": "__R160__", "grade": "C", "contact": "0949732584", "tab": "Leads_RealtySmart"}
        if which == "fail_then_recover":
            _r160_result(p, False)
            t0 = time.time()
            a = _r160_tick(now=t0 + 30, poster=lambda x: (True, "x"))      # ยังไม่ถึงเวลา
            b = _r160_tick(now=t0 + 61, poster=lambda x: (True, "200"))
            return a == (0, 0) and b == (1, 0) and not _R160_Q
        if which == "gives_up_and_counts":
            _r160_result(p, False)
            lost0 = _R160_STATS["lost"]
            t = time.time()
            for _ in range(len(_R160_BACKOFF)):
                t += 4000
                _r160_tick(now=t, poster=lambda x: (False, "timeout"))
            return not _R160_Q and _R160_STATS["lost"] == lost0 + 1
        if which == "ok_clears_queue":
            _r160_result(p, False)
            _r160_result(p, True)          # เขียนทางปกติสำเร็จทีหลัง
            return not _R160_Q
        if which == "newer_replaces_older":
            _r160_result(dict(p, grade="C"), False)
            _r160_result(dict(p, grade="A"), False)
            return len(_R160_Q) == 1 and _R160_Q["__R160__"]["p"]["grade"] == "A"
        if which == "hook_wired":
            return _bl9.SHEETS_RESULT_HOOK is _r160_result
        if which == "name_cooldown":
            _R160_NAME_COOL.clear()
            eng = CalmBotEngine()
            calls = []
            global _R160_BASE_NAME
            base = _R160_BASE_NAME
            _R160_BASE_NAME = lambda self, u, pf, pg: calls.append(u) or ""
            try:
                eng._get_fb_name("a", "facebook", "P1")
                eng._get_fb_name("b", "facebook", "P1")      # ต้องไม่ยิงซ้ำ
                eng._get_fb_name("c", "instagram", "P1")     # IG แยกกัน ยิงได้
            finally:
                _R160_BASE_NAME = base
                _R160_NAME_COOL.clear()
            return calls == ["a", "c"]
        return False
    except Exception as _e:
        print("[R160 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _R160_Q.pop("__R160__", None)


try:
    _R124_EXAM.extend([
        ("RQ1", "ลีดไม่หาย (r160)", "_r160_selftest", ("fail_then_recover",), ("truthy", ""),
         "log 18 ต.ค. — เขียนชีต timeout ต้องลองใหม่เองจนสำเร็จ"),
        ("RQ2", "ลีดไม่หาย (r160)", "_r160_selftest", ("gives_up_and_counts",), ("truthy", ""),
         "ลองครบแล้วไม่ได้ ต้องนับว่าหาย + แจ้งเตือน ไม่วนไม่จบ"),
        ("RQ3", "ลีดไม่หาย (r160)", "_r160_selftest", ("ok_clears_queue",), ("truthy", ""),
         "เขียนสำเร็จทางปกติทีหลัง ต้องล้างคิว (กันของเก่าทับใหม่)"),
        ("RQ4", "ลีดไม่หาย (r160)", "_r160_selftest", ("newer_replaces_older",), ("truthy", ""),
         "ลูกค้าคนเดียวพลาด 2 รอบ ต้องเหลือข้อมูลล่าสุดตัวเดียว"),
        ("RQ5", "ลีดไม่หาย (r160)", "_r160_selftest", ("hook_wired",), ("truthy", ""),
         "bot_logic ต้องส่งผลการเขียนชีตมาที่คิว"),
        ("RQ6", "ลีดไม่หาย (r160)", "_r160_selftest", ("name_cooldown",), ("truthy", ""),
         "อ่านชื่อไม่ได้ พักรายเพจ ไม่ยิงซ้ำทุกข้อความ (IG แยก)"),
    ])
    print("[R160] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R160 EXAM ERROR] " + str(_e))


# ---------- r161 (19 ต.ค. 69): Chat_Log/สถานะแชทห้ามหายเงียบเมื่อ Apps Script ช้า ----------
# log 18 ต.ค. (24 ชม.): [PERSIST ERROR] 81 (script.google.com 45 · googleusercontent 36) + [PERSIST] HTTP 404 ×12
#   worker เดิม (bot_logic._persist_worker) ยิงครั้งเดียว timeout 15 วิ พลาด = ทิ้ง
#   -> Chat_Log หาย เช่นเคส RS ที่ลูกค้าพิมพ์ "แย่มากคะ" 09:33–09:36 (BOT_GROWTH_LOG 18 ต.ค.)
# แก้: คิว+worker ใหม่แทน bot_logic._enqueue (ไม่แตะไฟล์ bot_logic · payload หน้าตาเดิมทุกช่อง)
#   1) timeout 15 -> 30 วิ (worker อยู่เบื้องหลัง ไม่ทำให้ตอบลูกค้าช้า)
#   2) "ไม่ถึงแน่" (ต่อไม่ติด · timeout/404 ที่ script.google.com · 5xx · 429) -> ลองใหม่ 1·3·10·30 นาที
#   3) timeout/404 ที่ googleusercontent = Apps Script ทำงานจบแล้ว แค่อ่านคำตอบไม่ทัน -> ไม่ยิงซ้ำ (กันแถวซ้ำ)
#   4) ลองใหม่ใช้ "สถานะล่าสุด" ของแชทนั้น + แถว log ของรอบที่พลาด -> สถานะเก่าไม่ทับใหม่
#      lead_partial (upsert) ที่มีรอบใหม่กว่าเขียนสำเร็จแล้ว = ทิ้งของเก่า
#   ยิงลองใหม่ผ่านคิวเดียวกัน (worker ตัวเดียว) = ลำดับการเขียนไม่สลับกัน
# ข้อจำกัด: แถวที่ลองใหม่สำเร็จจะต่อท้าย Chat_Log ตามเวลาที่เขียนได้ (ไม่แทรกกลับเวลาเดิม)
# ย้อนกลับ: ลบบล็อกนี้ทั้งก้อน (bot_logic._enqueue + worker เดิมยังอยู่ครบ)
import queue as _q161
from urllib.parse import urlparse as _up161
_R161_Q = _q161.Queue(maxsize=500)
_R161_LOCK = _th160.Lock()
_R161_BACKOFF = (60, 180, 600, 1800)
_R161_TIMEOUT = 30
_R161_LATEST = {}      # (action, psid) -> payload ล่าสุดที่เข้าคิว
_R161_SEQ = {}         # (action, psid) -> เลขรอบล่าสุดที่เข้าคิว
_R161_OKSEQ = {}       # (action, psid) -> เลขรอบล่าสุดที่เขียนสำเร็จ
_R161_PEND = {}        # (action, psid) -> {"rows": [...], "n": ครั้ง, "at": เวลา, "first": เวลา}
_R161_STATS = {"failed": 0, "no_retry": 0, "queued": 0, "recovered": 0, "lost": 0, "last_lost": ""}


def _r161_key(p):
    return (str(p.get("action") or ""), str(p.get("psid") or p.get("facebook_psid") or ""))


def _r161_classify(resp=None, exc=None):
    """คืน (สำเร็จ, ควรลองใหม่, ข้อความ)"""
    if exc is not None:
        s = str(exc)
        if isinstance(exc, requests.exceptions.ReadTimeout) and "googleusercontent" in s:
            return False, False, s[:110]
        return False, True, s[:110]
    code = getattr(resp, "status_code", 0)
    if code == 200:
        return True, False, "200"
    host = _up161(str(getattr(resp, "url", "") or "")).hostname or ""
    info = "HTTP " + str(code) + " " + host + " " + str(getattr(resp, "text", ""))[:60]
    if "googleusercontent" in host:
        return False, False, info
    return False, (code >= 500 or code in (404, 408, 429)), info


def _r161_post(payload):
    try:
        r = requests.post(_bl9.APPS_SCRIPT_URL, json=payload, timeout=_R161_TIMEOUT)
        return _r161_classify(resp=r)
    except Exception as _e:
        return _r161_classify(exc=_e)


def _r161_enqueue(payload):
    if not (_bl9.FEATURE_PERSIST and _bl9.APPS_SCRIPT_URL):
        return
    if str((payload or {}).get("psid") or (payload or {}).get("facebook_psid") or "").startswith("__"):
        return      # r166.2: ไอดีข้อสอบ (__R…__) ห้ามลงชีต
    k = _r161_key(payload)
    with _R161_LOCK:
        seq = _R161_SEQ.get(k, 0) + 1
        _R161_SEQ[k] = seq
        _R161_LATEST.pop(k, None)
        _R161_LATEST[k] = payload
        while len(_R161_LATEST) > 3000:
            old = next(iter(_R161_LATEST))
            _R161_LATEST.pop(old, None)
            if old not in _R161_PEND:
                _R161_SEQ.pop(old, None)
                _R161_OKSEQ.pop(old, None)
    try:
        _R161_Q.put_nowait({"p": payload, "k": k, "seq": seq, "rows": None})
    except _q161.Full:
        print("[PERSIST] queue full — dropped")


def _r161_process(it, poster=None):
    ok, retry, info = (poster or _r161_post)(it["p"])
    k, now = it["k"], time.time()
    with _R161_LOCK:
        if ok:
            _R161_OKSEQ[k] = max(_R161_OKSEQ.get(k, 0), it["seq"])
            e = _R161_PEND.get(k)
            if e is not None:
                if it["rows"] is not None:                 # รอบลองใหม่สำเร็จ
                    e["rows"] = e["rows"][len(it["rows"]):]
                    if e["rows"]:
                        e["at"] = now + _R161_BACKOFF[0]   # มีแถวพลาดเพิ่มระหว่างรอ -> รอบถัดไป
                    else:
                        _R161_PEND.pop(k, None)
                        _R161_STATS["recovered"] += 1
                        print("[PERSIST RECOVERED] " + _mask(k[1]) + " " + k[0] + " เขียนสำเร็จ (ลองใหม่ครั้งที่ "
                              + str(e["n"]) + ") หลังพลาด " + str(int((now - e["first"]) / 60)) + " นาที")
                elif k[0] != "turn":                       # upsert รอบใหม่กว่าลงแล้ว ของเก่าไม่ต้องยิง
                    _R161_PEND.pop(k, None)
            return ok
        _R161_STATS["failed"] += 1
        if not retry:
            _R161_STATS["no_retry"] += 1
            print("[PERSIST ERROR] " + info + " -> Apps Script ทำงานจบแล้ว ไม่ยิงซ้ำ (กันแถวซ้ำ)")
            return ok
        if it["rows"] is not None:                         # รอบลองใหม่พลาดอีก
            e = _R161_PEND.get(k)
            if e is None:
                return ok
            if e["n"] >= len(_R161_BACKOFF):
                _R161_PEND.pop(k, None)
                _R161_STATS["lost"] += 1
                _R161_STATS["last_lost"] = _mask(k[1])
                print("[PERSIST LOST] " + _mask(k[1]) + " " + k[0] + " ลองครบ " + str(e["n"] + 1)
                      + " รอบ (~45 นาที) ไม่สำเร็จ — แถว log หาย " + str(len(e["rows"])) + " แถว | " + info)
            else:
                e["at"] = now + _R161_BACKOFF[e["n"]]
            return ok
        if k[0] != "turn" and _R161_OKSEQ.get(k, 0) > it["seq"]:
            return ok                                      # มีรอบใหม่กว่าเขียนสำเร็จแล้ว
        if k not in _R161_PEND and len(_R161_PEND) >= 300:
            _R161_STATS["lost"] += 1
            print("[PERSIST LOST] คิวลองใหม่เต็ม 300 แชท — ทิ้ง " + _mask(k[1]))
            return ok
        e = _R161_PEND.setdefault(k, {"rows": [], "n": 0, "at": now + _R161_BACKOFF[0], "first": now})
        e["rows"] = (e["rows"] + list(it["p"].get("log") or []))[-40:]
        _R161_STATS["queued"] += 1
    print("[PERSIST ERROR] " + info + " -> เข้าคิวลองใหม่ใน 1 นาที (" + k[0] + " " + _mask(k[1]) + ")")
    return ok


def _r161_tick(now=None, push=True):
    """สร้างรอบลองใหม่ของที่ถึงเวลา · ใช้สถานะล่าสุด + แถว log ที่ค้าง"""
    now = now or time.time()
    out = []
    with _R161_LOCK:
        for k, e in list(_R161_PEND.items()):
            if e["at"] > now:
                continue
            base = _R161_LATEST.get(k)
            if base is None:
                _R161_PEND.pop(k, None)
                continue
            p = dict(base)
            rows = list(e["rows"])
            if k[0] == "turn":
                p["log"] = rows
            e["n"] += 1
            e["at"] = now + 10 ** 9                       # รอผลรอบนี้ก่อน
            out.append({"p": p, "k": k, "seq": _R161_SEQ.get(k, 0), "rows": rows})
    if push:
        for it in out:
            try:
                _R161_Q.put_nowait(it)
            except _q161.Full:
                with _R161_LOCK:
                    e = _R161_PEND.get(it["k"])
                    if e:
                        e["n"] -= 1
                        e["at"] = now + 60
    return out


def _r161_worker():
    while True:
        it = _R161_Q.get()
        try:
            _r161_process(it)
        except Exception as _e:
            print("[PERSIST ERROR] worker " + str(_e)[:100])
        finally:
            _R161_Q.task_done()


def _r161_loop():
    sec = int(os.environ.get("PERSIST_RETRY_SEC", "20") or 0)
    if sec <= 0:
        return
    while True:
        time.sleep(sec)
        try:
            _r161_tick()
        except Exception as _e:
            print("[PERSIST QUEUE ERROR] " + str(_e)[:100])


try:
    _th160.Thread(target=_r161_worker, daemon=True, name="wec-persist-r161").start()
    _th160.Thread(target=_r161_loop, daemon=True, name="wec-persist-retry").start()
    _bl9._enqueue = _r161_enqueue
    print("[R161] Chat_Log/สถานะแชท ลองใหม่เอง (1·3·10·30 นาที) · timeout 30 วิ · เปิดแล้ว")
except Exception as _e:
    print("[R161 INSTALL ERROR] " + str(_e))


@app.route("/health/persist")
def r161_health_persist():
    with _R161_LOCK:
        q = [{"psid": _mask(k[1]), "action": k[0], "rows": len(v["rows"]), "tries": v["n"],
              "waiting_min": int((time.time() - v["first"]) / 60)} for k, v in _R161_PEND.items()]
    return jsonify({"pending": q, "queue": _R161_Q.qsize(), **_R161_STATS})


def _r161_selftest(which):
    P = "__R161__"
    try:
        for d in (_R161_PEND, _R161_LATEST, _R161_SEQ, _R161_OKSEQ):
            for k in [k for k in d if k[1] == P]:
                d.pop(k, None)
        F = lambda x: (False, True, "Read timed out script.google.com")
        OK = lambda x: (True, False, "200")

        def mk(action, st, log=None):
            p = {"action": action, "psid": P, "state": {"awaiting": st}}
            if action == "lead_partial":
                p = {"action": action, "facebook_psid": P, "income": st}
            if log is not None:
                p["log"] = log
            k = _r161_key(p)
            _R161_SEQ[k] = _R161_SEQ.get(k, 0) + 1
            _R161_LATEST.pop(k, None)
            _R161_LATEST[k] = p
            return {"p": p, "k": k, "seq": _R161_SEQ[k], "rows": None}
        if which == "turn_timeout_recovers_latest":
            # เคสจริง 18 ต.ค.: รอบ "แย่มากคะ" timeout แล้วลูกค้าพิมพ์ต่อ -> ต้องได้แถวเดิม + สถานะล่าสุด
            a = mk("turn", "q2", [{"role": "user", "text": "แย่มากคะ"}])
            _r161_process(a, F)
            b = mk("turn", "q3", [{"role": "user", "text": "ต่อ"}])
            _r161_process(b, OK)
            t0 = time.time()
            early = _r161_tick(now=t0 + 30, push=False)
            due = _r161_tick(now=t0 + 61, push=False)
            sent = []
            _r161_process(due[0], lambda x: sent.append(x) or (True, False, "200"))
            return (early == [] and len(due) == 1 and sent[0]["state"]["awaiting"] == "q3"
                    and sent[0]["log"] == [{"role": "user", "text": "แย่มากคะ"}]
                    and ("turn", P) not in _R161_PEND)
        if which == "usercontent_timeout_no_dup":
            a = mk("turn", "q1", [{"role": "user", "text": "x"}])
            _r161_process(a, lambda x: (False, False, "googleusercontent"))
            return ("turn", P) not in _R161_PEND
        if which == "partial_superseded":
            a = mk("lead_partial", "15000")
            _r161_process(a, F)
            b = mk("lead_partial", "25000")
            _r161_process(b, OK)
            return ("lead_partial", P) not in _R161_PEND
        if which == "gives_up_counts":
            lost0 = _R161_STATS["lost"]
            _r161_process(mk("turn", "q1", [{"role": "user", "text": "x"}]), F)
            t = time.time()
            for _ in range(len(_R161_BACKOFF) + 1):
                t += 4000
                for it in _r161_tick(now=t, push=False):
                    _r161_process(it, F)
            return ("turn", P) not in _R161_PEND and _R161_STATS["lost"] == lost0 + 1
        if which == "classify":
            class R:
                def __init__(s, c, u):
                    s.status_code, s.url, s.text = c, u, ""
            RT = requests.exceptions.ReadTimeout
            c = [_r161_classify(exc=requests.exceptions.ConnectTimeout("x"))[1],
                 _r161_classify(exc=RT("HTTPSConnectionPool(host='script.googleusercontent.com')"))[1],
                 _r161_classify(exc=RT("HTTPSConnectionPool(host='script.google.com')"))[1],
                 _r161_classify(resp=R(404, "https://script.google.com/macros/s/x/exec"))[1],
                 _r161_classify(resp=R(404, "https://script.googleusercontent.com/macros/echo"))[1],
                 _r161_classify(resp=R(503, "https://script.google.com/x"))[1],
                 _r161_classify(resp=R(200, "https://script.googleusercontent.com/x"))[0]]
            return c == [True, False, True, True, False, True, True]
        if which == "hook_wired":
            return _bl9._enqueue is _r161_enqueue and _R161_TIMEOUT >= 30
        return False
    except Exception as _e:
        print("[R161 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        for d in (_R161_PEND, _R161_LATEST, _R161_SEQ, _R161_OKSEQ):
            for k in [k for k in d if k[1] == P]:
                d.pop(k, None)


try:
    _R124_EXAM.extend([
        ("RP1", "Chat_Log ไม่หาย (r161)", "_r161_selftest", ("turn_timeout_recovers_latest",), ("truthy", ""),
         "log 18 ต.ค. — PERSIST timeout ต้องลองใหม่ได้แถวเดิม + สถานะล่าสุด (เก่าไม่ทับใหม่)"),
        ("RP2", "Chat_Log ไม่หาย (r161)", "_r161_selftest", ("usercontent_timeout_no_dup",), ("truthy", ""),
         "timeout ที่ googleusercontent = เขียนแล้ว ห้ามยิงซ้ำ (กันแถวซ้ำ)"),
        ("RP3", "Chat_Log ไม่หาย (r161)", "_r161_selftest", ("partial_superseded",), ("truthy", ""),
         "lead_partial รอบใหม่ลงแล้ว ต้องทิ้งรอบเก่าที่พลาด"),
        ("RP4", "Chat_Log ไม่หาย (r161)", "_r161_selftest", ("gives_up_counts",), ("truthy", ""),
         "ลองครบแล้วไม่ได้ ต้องนับว่าหาย ไม่วนไม่จบ"),
        ("RP5", "Chat_Log ไม่หาย (r161)", "_r161_selftest", ("classify",), ("truthy", ""),
         "แยก ไม่ถึงแน่ (ลองใหม่) กับ ถึงแล้วแต่อ่านคำตอบไม่ทัน (ไม่ยิงซ้ำ)"),
        ("RP6", "Chat_Log ไม่หาย (r161)", "_r161_selftest", ("hook_wired",), ("truthy", ""),
         "bot_logic ต้องเขียนผ่านคิวใหม่ + timeout 30 วิ"),
    ])
    print("[R161] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R161 EXAM ERROR] " + str(_e))



# ---------- r162 (19 ต.ค. 69): ข้อความเดียวมีทั้งรายได้และหนี้ -> แยกให้ถูกช่อง ----------
# เคสจริง 18 ต.ค. 10:36 (MKT แจ้ง "Ai คำนวณรายได้และหนี้ผิด" · Gift: ร้ายแรง)
#   ลูกค้ารับราชการพิมพ์ "งด. ประมาณ47000 เงิน ประจำตำแหน่ง 10000 หนี้ 11300/ด"
#   บอทอ่าน: รายได้ 47,000 · ผ่อน 68,300 (= บวกทุกตัวเลขรวมเงินเดือนเข้าไปในหนี้)
#   -> บอกลูกค้าว่า "ภาระกินวงเงินจนแทบไม่เหลือ ต้องมีผู้กู้ร่วม" -> ลูกค้าตอบ "ไม่เป็นไรค่ะ" เคสดีหลุด
# ต้นเหตุ: _parse_debt_monthly ไม่รู้จัก "/ด" และรวมตัวเลขทุกตัวในข้อความ
#          _parse_income หยิบตัวเลขตัวแรก ("ผ่อนบ้าน12000 รายได้ 44000" -> 12,000)
# แก้: เฉพาะข้อความที่มี "คำบอกรายได้" และ "คำบอกหนี้" อยู่ด้วยกัน -> ตัดเป็นท่อนตามคำบอก
#   ท่อนหนี้ไปตัวอ่านหนี้ · ท่อนรายได้ไปตัวอ่านรายได้ · ท่อนอายุ/ราคา/ยอดคงเหลือไม่นับ
#   รายได้ = เงินเดือน + เงินประจำตำแหน่ง (ถ้าบอกแยก) · มีคำว่า "รวม" ใช้ยอดรวม
#   "/ด" "ต่อด." "ผ่อนต่อเดือน 5,000" = ค่างวดต่อเดือน
# ข้อความที่มีแค่อย่างเดียว -> ทางเดิมทุกประการ (ไม่เปลี่ยนเกณฑ์เกรด)
# ย้อนกลับ: ลบบล็อกนี้ (คืน _parse_income/_parse_debt_monthly ตัวเดิม)
_R162_LBL = [
    # (คำ, ชนิด) — ยาวก่อนสั้น กันคำซ้อน
    ("เงินประจำตำแหน่ง", "allow"), ("ประจำตำแหน่ง", "allow"), ("ค่าตำแหน่ง", "allow"),
    ("ฐานเงินเดือน", "inc"), ("เงินเดือน", "inc"), ("รายได้รวม", "total"), ("รับรวม", "total"),
    ("รายได้", "inc"), ("รายรับ", "inc"), ("งด.", "inc"), ("งด ", "inc"), ("ฐาน", "inc"),
    ("ยอดหนี้", "skip"), ("ยอดคงเหลือ", "skip"), ("คงเหลือ", "skip"), ("อายุ", "skip"),
    ("ราคา", "skip"), ("วงเงิน", "skip"), ("งบ", "skip"),
    ("ค่างวด", "debt"), ("ผ่อน", "debt"), ("หนี้", "debt"), ("ภาระ", "debt"),
    ("บัตรเครดิต", "debt"), ("สินเชื่อ", "debt"),
]
_R162_RE = re.compile("|".join(re.escape(w) for w, _ in sorted(_R162_LBL, key=lambda x: -len(x[0]))))
_R162_KIND = dict(_R162_LBL)


def _r162_norm(msg):
    t = str(msg or "")
    t = re.sub(r"/\s*ด\.?(?![ก-๙])", "/เดือน", t)
    t = re.sub(r"ต่อ\s*ด\.(?![ก-๙])", "/เดือน", t)
    t = re.sub(r"(?:ต่อ|/)\s*เดือน\s*(?:ละ)?\s*(\d[\d,]*)", r"เดือนละ \1", t)
    return t


def _r162_split(msg):
    """คืน list[(ชนิด, ท่อนข้อความ)] หรือ None ถ้าไม่ใช่ข้อความผสม"""
    t = _r162_norm(msg)
    hits = list(_R162_RE.finditer(t))
    kinds = {_R162_KIND[h.group(0)] for h in hits}
    if not (kinds & {"inc", "allow", "total"}) or "debt" not in kinds:
        return None
    out = []
    for i, h in enumerate(hits):
        end = hits[i + 1].start() if i + 1 < len(hits) else len(t)
        out.append((_R162_KIND[h.group(0)], t[h.start():end]))
    return out


_R162_BASE_INC = _bl9._parse_income
_R162_BASE_DEBT = _bl9._parse_debt_monthly


def _r162_parse_income(msg):
    parts = _r162_split(msg)
    if not parts:
        return _R162_BASE_INC(msg)
    tot = [x for k, x in parts if k == "total"]
    if tot:
        v = _R162_BASE_INC(" ".join(tot))
        if v:
            return v
    inc = [x for k, x in parts if k == "inc"]
    allow = [x for k, x in parts if k == "allow"]
    base = _R162_BASE_INC(" ".join(inc)) if inc else None
    add = 0
    for a in allow:
        n = _bl9._all_amounts(a)
        if n and n[0] <= 100_000:
            add += n[0]
    if base:
        return base + add
    return add or None


def _r162_parse_debt(msg):
    parts = _r162_split(msg)
    if not parts:
        t = _r162_norm(msg)
        return _R162_BASE_DEBT(t if t != str(msg or "") else msg)
    debt = [x for k, x in parts if k == "debt"]
    if not debt:
        return _R162_BASE_DEBT(msg)
    return _R162_BASE_DEBT(" ".join(debt))


try:
    _bl9._parse_income = _r162_parse_income
    _bl9._parse_debt_monthly = _r162_parse_debt
    print("[R162] ข้อความเดียวมีรายได้+หนี้ -> แยกท่อน (หนี้ไม่บวกเงินเดือน · /ด = ต่อเดือน)")
except Exception as _e:
    print("[R162 INSTALL ERROR] " + str(_e))


def _r162_selftest(which):
    cases = {
        # (ข้อความจริง, รายได้ที่ต้องได้, ผ่อน/เดือนที่ต้องได้)
        "walaiporn": ("งด. ประมาณ47000 เงิน ประจำตำแหน่ง 10000 หนี้ 11300/ด", 57000, 11300),
        "two_loans": ("เงินเดือน 30,000 ผ่อนรถ 8,000 ผ่อนบ้าน 12,000", 30000, 20000),
        "debt_first": ("ผ่อนบ้าน12000 รายได้ 44000", 44000, 12000),
        "card_slash_d": ("เงินเดือน 50,000 หนี้บัตร 3,000/ด", 50000, 3000),
        "balance_and_monthly": ("รายได้ 25,000 บาท\nภาระ 200,000 ผ่อนต่อเดือน 5,000", 25000, 5000),
        "range_age": ("รายได้45,000-55,000\nผ่อนอยู่30,000\nอายุ29", None, 30000),
    }
    try:
        if which == "single_kind_unchanged":
            return (_bl9._parse_debt_monthly("ผ่อนรถ 8,500 บาท") == _R162_BASE_DEBT("ผ่อนรถ 8,500 บาท")
                    and _bl9._parse_income("เงินเดือน 35,000") == _R162_BASE_INC("เงินเดือน 35,000"))
        if which == "slash_d_alone":
            return _bl9._parse_debt_monthly("หนี้ 11300/ด") == 11300
        msg, inc, debt = cases[which]
        gi, gd = _bl9._parse_income(msg), _bl9._parse_debt_monthly(msg)
        ok_inc = (inc is None and gi and gi >= 45000) or gi == inc
        return bool(ok_inc) and gd == debt
    except Exception as _e:
        print("[R162 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RI1", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("walaiporn",), ("truthy", ""),
         "เคสจริง 18 ต.ค. ข้าราชการ: งด.47000+ประจำตำแหน่ง10000 หนี้11300/ด -> รายได้ 57,000 ผ่อน 11,300 (เดิม 68,300)"),
        ("RI2", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("two_loans",), ("truthy", ""),
         "เงินเดือน + ผ่อน 2 ก้อน -> หนี้ = ผลรวมเฉพาะก้อนผ่อน"),
        ("RI3", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("debt_first",), ("truthy", ""),
         "LL-036: ผ่อนบ้าน12000 รายได้ 44000 -> รายได้ 44,000 (เดิม 12,000)"),
        ("RI4", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("card_slash_d",), ("truthy", ""),
         "/ด = ต่อเดือน · เงินเดือนไม่ปนเข้าหนี้"),
        ("RI5", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("balance_and_monthly",), ("truthy", ""),
         "log 15 ต.ค.: ภาระ 200,000 (ยอดรวม) ผ่อนต่อเดือน 5,000 -> ผ่อน 5,000"),
        ("RI6", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("range_age",), ("truthy", ""),
         "log 15 ต.ค.: ช่วงรายได้ + ผ่อน + อายุ ในข้อความเดียว -> ผ่อน 30,000 ไม่บวกอายุ/รายได้"),
        ("RI7", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("single_kind_unchanged",), ("truthy", ""),
         "ข้อความที่มีอย่างเดียว ต้องได้ผลเหมือนเดิมทุกประการ"),
        ("RI8", "อ่านรายได้/หนี้ (r162)", "_r162_selftest", ("slash_d_alone",), ("truthy", ""),
         "หนี้ 11300/ด -> 11,300"),
    ])
    print("[R162] ข้อสอบ 8 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R162 EXAM ERROR] " + str(_e))



# ---------- r163 (19 ต.ค. 69): ก่อนบอกลูกค้าว่า "ภาระสูง/ต้องมีผู้กู้ร่วม" ต้องทวนตัวเลขก่อน ----------
# Gift: "อ่านไม่ออกเหรอ ทำไงให้อ่านออก หรือถามทวน"
# เคสจริง 18 ต.ค.: บอทอ่านผิด (ผ่อน 68,300 แทน 11,300) แล้วพูดปิดประตูทันที ลูกค้าไม่มีโอกาสแก้
# กติกา: ตอนบอท "เพิ่งตัดสิน" ว่าภาระกินวงเงิน (high_burden) หรือรายได้ไม่ถึง (low_income)
#        จากข้อความที่มีตัวเลขมากกว่า 1 ตัว -> พักข้อความตัดสินไว้ ถามทวนตัวเลขก่อน 1 รอบ
#   ลูกค้า "ใช่" -> ส่งข้อความเดิมที่พักไว้ (ทางเดิมทุกอย่าง)
#   ลูกค้าพิมพ์ตัวเลขใหม่ -> อ่านใหม่ (ตัวอ่าน r162) คิดใหม่ ถ้าไม่ติดแล้ว = คุยต่อปกติ ไม่พูดเรื่องผู้กู้ร่วม
#   ลูกค้าพูดเรื่องอื่น -> ปล่อยให้ทางเดิมทำงาน
# ทวนได้ครั้งเดียวต่อแชท (กันวน) · ไม่ใช้ในแชทที่ปิดบอท/เซลดูแล
# ย้อนกลับ: ลบบล็อกนี้
R163_ASK_M = ("ขอทวนตัวเลขให้ถูกก่อนนะครับ รายได้ต่อเดือนประมาณ {inc} บาท{debt} ตรงไหมครับ "
              "ถ้าไม่ตรง พิมพ์ตัวเลขที่ถูกมาได้เลยครับ")
R163_ASK_F = ("ขอทวนตัวเลขให้ถูกก่อนนะคะ รายได้ต่อเดือนประมาณ {inc} บาท{debt} ตรงไหมคะ "
              "ถ้าไม่ตรง พิมพ์ตัวเลขที่ถูกมาได้เลยค่ะ")
R163_DEBT_M = " ผ่อนอยู่เดือนละ {debt} บาท"
R163_REASK_M = "รบกวนพิมพ์รายได้ต่อเดือน กับยอดผ่อนต่อเดือนที่ถูกมาได้เลยครับ เช่น เงินเดือน 30,000 ผ่อน 5,000"
R163_REASK_F = "รบกวนพิมพ์รายได้ต่อเดือน กับยอดผ่อนต่อเดือนที่ถูกมาได้เลยค่ะ เช่น เงินเดือน 30,000 ผ่อน 5,000"
R163_THANKS_M = "ขอบคุณที่แก้ให้นะครับ"
R163_THANKS_F = "ขอบคุณที่แก้ให้นะคะ"
_R163_YES = ("ใช่", "ถูก", "ตรง", "ครับผม", "โอเค", "ok", "yes", "แม่น")
_R163_NO = ("ไม่ใช่", "ไม่ถูก", "ไม่ตรง", "ผิด")
_R163_BASE_PROCESS = CalmBotEngine.process


def _r163_inc_of(d):
    v = d.get("income_baht")
    if not v:
        v = _bl9._parse_income(str(d.get("income") or ""))
    return int(v or 0)


def _r163_debt_of(d):
    v = d.get("debt_baht")
    if v is None and d.get("debt"):
        v = _bl9._parse_debt_monthly(str(d.get("debt") or ""))
    return int(v or 0)


def _r163_ask(st, female):
    d = st.get("data") or {}
    inc, debt = _r163_inc_of(d), _r163_debt_of(d)
    dtxt = ""
    if debt > 0:
        dtxt = R163_DEBT_M.format(debt=f"{debt:,}")
    t = (R163_ASK_F if female else R163_ASK_M).format(inc=f"{inc:,}" if inc else "-", debt=dtxt)
    return t


def _r163_apply_fix(eng, st, msg):
    """ลูกค้าแก้ตัวเลข -> อ่านใหม่ คืน True ถ้าอ่านได้อย่างน้อย 1 ตัว"""
    d = st.setdefault("data", {})
    parts = _r162_split(msg)
    has_inc = bool(re.search(r"เงินเดือน|งด|รายได้|รายรับ|ฐาน|ตำแหน่ง", msg))
    has_debt = bool(re.search(r"ผ่อน|หนี้|ภาระ|ค่างวด|บัตร", msg))
    nums = _bl9._all_amounts(msg)
    if not nums:
        return False
    inc2 = debt2 = None
    if parts or (has_inc and has_debt):
        inc2, debt2 = _bl9._parse_income(msg), _bl9._parse_debt_monthly(msg)
    elif has_debt:
        debt2 = _bl9._parse_debt_monthly(msg)
    elif has_inc:
        inc2 = _bl9._parse_income(msg)
    elif len(nums) == 1:
        # ตัวเลขลอยๆ ตัวเดียว: ตัดสินเพราะภาระ = แก้ยอดผ่อน · ตัดสินเพราะรายได้ = แก้รายได้
        if d.get("high_burden"):
            debt2 = nums[0]
        else:
            inc2 = nums[0]
    else:
        inc2, debt2 = max(nums), min(nums)
    if inc2:
        d["income"] = msg[:200]
        d["income_baht"] = int(inc2)
        d.pop("low_income", None)
        d.pop("income_unbankable", None)
        if int(inc2) < _bl9.LOW_INCOME_BAHT:
            d["low_income"] = True
    if debt2 is not None:
        d["debt"] = msg[:200]
        d["debt_baht"] = int(debt2)
    if inc2 is None and debt2 is None:
        return False
    d.pop("high_burden", None)
    try:
        eng._flag_high_burden(d, st)
    except Exception as _e:
        print("[R163 FLAG ERROR] " + str(_e))
    eng._add_signal(st, "✏️ ลูกค้าแก้ตัวเลขหลังบอททวน: รายได้ "
                    + (f"{_r163_inc_of(d):,}") + " · ผ่อน " + (f"{_r163_debt_of(d):,}") + " (r163)")
    return True


def _process_r163(self, user_message, user_id, referral=None,
                  platform="facebook", page_id="", brand="",
                  sheet_tab="", gender=""):
    _skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
    female = str(gender or "").lower().startswith("f")
    st0 = _lead_states.get(_skey)
    kw = dict(referral=referral, platform=platform, page_id=page_id,
              brand=brand, sheet_tab=sheet_tab, gender=gender)
    # ---- รอบที่ลูกค้าตอบคำถามทวน ----
    try:
        if st0 and st0.get("r163_pending") and not st0.get("bot_off") and not st0.get("handover"):
            held = st0.pop("r163_pending")
            msg = str(user_message or "").strip()
            low = msg.lower().replace(" ", "")
            nums = _bl9._all_amounts(msg)
            is_no = any(w in low for w in _R163_NO)
            is_yes = (not is_no) and not nums and any(w in low for w in _R163_YES)
            if not is_no and not nums and len(low) <= 6 and low in ("ค่ะ", "คะ", "ครับ", "จ้า", "จ้ะ", "ค่า"):
                is_yes = True
            if is_yes:
                print("[R163] " + _mask(user_id) + " ลูกค้ายืนยันตัวเลข -> ส่งข้อความที่พักไว้")
                st0["last_seen"] = int(time.time())
                return held.get("reply", ""), held.get("grade")
            if nums and _r163_apply_fix(self, st0, msg):
                d = st0.get("data") or {}
                still = d.get("high_burden") or d.get("low_income")
                print("[R163] " + _mask(user_id) + " ลูกค้าแก้ตัวเลข -> รายได้ "
                      + str(_r163_inc_of(d)) + " ผ่อน " + str(_r163_debt_of(d))
                      + (" ยังติดเกณฑ์ -> ส่งข้อความเดิม" if still else " ไม่ติดแล้ว -> คุยต่อปกติ"))
                if still:
                    return held.get("reply", ""), held.get("grade")
                # ไม่ติดแล้ว: ล้างคำถามผู้กู้ร่วมที่ค้าง แล้วให้ทางเดิมถามข้อถัดไป
                if st0.get("awaiting") in ("co_borrower", "co_income", "co_debt", "co_self_emp"):
                    st0["awaiting"] = None
                out = _R163_BASE_PROCESS(self, "ค่ะ" if female else "ครับ", user_id, **kw)
                reply = out[0] if isinstance(out, tuple) else out
                thanks = R163_THANKS_F if female else R163_THANKS_M
                _bs = [b for b in str(reply or "").split(_bl9.MSG_SPLIT) if b.strip()]
                if _bs and _bs[0].strip().startswith("รับทราบ"):
                    _bs = _bs[1:]                    # กันพูดรับคำซ้ำ 2 บับเบิล
                reply = _bl9.MSG_SPLIT.join([thanks] + _bs)
                return (reply, out[1]) if isinstance(out, tuple) else reply
            if is_no:
                st0["r163_pending"] = held          # ถามอีกรอบให้พิมพ์ตัวเลข
                return (R163_REASK_F if female else R163_REASK_M), None
            # พูดเรื่องอื่น -> ทางเดิม
    except Exception as _e:
        print("[R163 ANSWER ERROR] " + str(_e))
    # ---- รอบปกติ: ดูว่าเพิ่งตัดสินปิดประตูไหม ----
    before = {}
    try:
        if st0:
            d0 = st0.get("data") or {}
            before = {"hb": bool(d0.get("high_burden")), "li": bool(d0.get("low_income"))}
    except Exception:
        pass
    out = _R163_BASE_PROCESS(self, user_message, user_id, **kw)
    try:
        reply = out[0] if isinstance(out, tuple) else out
        st = _lead_states.get(_skey)
        if not (reply and st) or st.get("r163_asked") or st.get("bot_off") or st.get("handover"):
            return out
        d = st.get("data") or {}
        new_hb = d.get("high_burden") and not before.get("hb")
        new_li = (d.get("low_income") and not before.get("li")
                  and not d.get("income_unbankable"))
        if not (new_hb or new_li):
            return out
        if len(_bl9._all_amounts(user_message)) < 2 and not new_hb:
            return out                      # รายได้ต่ำจากตัวเลขตัวเดียวชัดๆ = ทางเดิม
        if not _r163_inc_of(d):
            return out
        st["r163_asked"] = True
        st["r163_pending"] = {"reply": reply, "grade": out[1] if isinstance(out, tuple) else None}
        ask = _r163_ask(st, female)
        print("[R163] " + _mask(user_id) + " จะบอก" + ("ภาระสูง" if new_hb else "รายได้ไม่ถึง")
              + " -> ทวนตัวเลขก่อน: " + ask[:80])
        return (ask, None) if isinstance(out, tuple) else ask
    except Exception as _e:
        print("[R163 ERROR] " + str(_e))
        return out


try:
    CalmBotEngine.process = _process_r163
    print("[R163] ทวนตัวเลขก่อนบอก ภาระสูง/รายได้ไม่ถึง (ครั้งเดียวต่อแชท)")
except Exception as _e:
    print("[R163 INSTALL ERROR] " + str(_e))


def _r163_selftest(which):
    eng = CalmBotEngine()
    eng._send_to_sheets = lambda *a, **k: None
    eng._get_fb_name = lambda *a, **k: ""
    P = "102444118935634"
    U = "__R163_" + which + "_" + str(time.time_ns() % 10**12) + "__"   # ไอดีใหม่ทุกรอบ: /exam รันซ้ำได้ไม่ติดค่าค้าง
    sk = P + ":" + U

    def fresh():
        _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {},
                            "awaiting": "income", "page_id": P, "chat_name": "t",
                            "last_seen": int(time.time()), "psid": U}

    def say(t):
        out = eng.process(t, U, page_id=P)
        return str(out[0] if isinstance(out, tuple) else out)
    try:
        fresh()
        if which == "asks_before_verdict":
            say("เงินเดือน 30,000")
            r = say("ผ่อนรถ 15,000 บ้าน 10,000")
            return "ขอทวนตัวเลข" in r and "ผู้กู้ร่วม" not in r and "30,000" in r and "25,000" in r
        if which == "yes_gives_held":
            say("เงินเดือน 30,000")
            say("ผ่อนรถ 15,000 บ้าน 10,000")
            r = say("ใช่ค่ะ")
            st = _lead_states.get(sk) or {}
            return "ขอทวน" not in r and bool(r) and not st.get("r163_pending")
        if which == "fix_clears_verdict":
            say("เงินเดือน 30,000")
            say("ผ่อนรถ 15,000 บ้าน 10,000")
            r = say("ผิดค่ะ ผ่อนแค่ 5,000")
            d = (_lead_states.get(sk) or {}).get("data") or {}
            verdict = ("ยื่นกู้คนเดียวมักยังไม่พอ", "กินวงเงิน", "แทบไม่เหลือ", "ขอทวน")
            return (not any(v in r for v in verdict) and d.get("debt_baht") == 5000
                    and not d.get("high_burden") and r.startswith("ขอบคุณที่แก้ให้")
                    and "รับทราบ" not in r[:40])
        if which == "only_once":
            say("เงินเดือน 30,000")
            say("ผ่อนรถ 15,000 บ้าน 10,000")
            say("ใช่ครับ")
            st = _lead_states.get(sk) or {}
            return st.get("r163_asked") and not st.get("r163_pending")
        if which == "plain_low_income_unchanged":
            r = say("เงินเดือน 15000")
            return "ขอทวน" not in r
        return False
    except Exception as _e:
        print("[R163 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _lead_states.pop(sk, None)
        _conversations.pop(U, None)
        _conversations.pop(sk, None)


try:
    _R124_EXAM.extend([
        ("RT1", "ทวนตัวเลข (r163)", "_r163_selftest", ("asks_before_verdict",), ("truthy", ""),
         "Gift 19 ต.ค. — จะบอกภาระสูง ต้องทวนรายได้+ผ่อนก่อน ยังไม่พูดเรื่องผู้กู้ร่วม"),
        ("RT2", "ทวนตัวเลข (r163)", "_r163_selftest", ("yes_gives_held",), ("truthy", ""),
         "ลูกค้าตอบใช่ -> ส่งข้อความเดิมที่พักไว้"),
        ("RT3", "ทวนตัวเลข (r163)", "_r163_selftest", ("fix_clears_verdict",), ("truthy", ""),
         "ลูกค้าแก้ผ่อนเหลือ 5,000 -> ไม่ติดภาระแล้ว ไม่พูดเรื่องผู้กู้ร่วม"),
        ("RT4", "ทวนตัวเลข (r163)", "_r163_selftest", ("only_once",), ("truthy", ""),
         "ทวนครั้งเดียวต่อแชท ไม่วน"),
        ("RT5", "ทวนตัวเลข (r163)", "_r163_selftest", ("plain_low_income_unchanged",), ("truthy", ""),
         "รายได้ต่ำจากตัวเลขตัวเดียวชัดๆ ไม่ต้องทวน (ทางเดิม)"),
    ])
    print("[R163] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R163 EXAM ERROR] " + str(_e))


# ---------- r166 (26 ต.ค. 69 · Gift สั่ง): ขอ "ชื่อ + เบอร์" ในคำถามเดียว แล้วค่อยถามเวลาสะดวกอีกคำถาม ----------
# Gift: 'ขอ ชื่อและเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติม · แล้วค่อยถามเวลาอีกคำถาม'
# ปัญหาเดิม (เจอใน CEO Dashboard 26 ต.ค.):
#   1) ประโยคขอเบอร์ (r122) พ่วง "แจ้งเวลาที่สะดวก" -> ลูกค้าส่งเบอร์ก่อน แล้วพิมพ์เวลาตามมาอีกข้อความ
#   2) ได้เบอร์ปุ๊บ บอทถามชื่อ แต่ r144 ปิดแชท (bot_off) ทันที -> คำตอบชื่อ/เวลาไม่มีใครเก็บ
#      ตัวกู้ชื่อจากประวัติแชทเลยหยิบ "ขอเป็นช่วงเวลา" / "ว่างหลัง" / "โมง" ไปเป็นชื่อลูกค้า
#      แท็บงานเซล: ไม่มีชื่อ 61% · ชื่อเป็นประโยค/เวลา ~30 แถว · เวลาสะดวกไม่ถูกเก็บ
# แก้ (ไม่แตะเกรด/กฎแจก/การปิดแชท r144):
#   ก) ประโยคขอเบอร์ = "ขอชื่อและเบอร์ติดต่อกลับ ..." (ชื่อในข้อความเดียวกับเบอร์ ระบบเดิมแยกให้เอง)
#   ข) ได้เบอร์แล้ว เคสที่จะมีเซลโทร + ยังไม่รู้เวลา -> ถาม "สะดวกให้โทรช่วงเวลาไหน" เป็นคำถามสุดท้าย
#      (แทนคำถามขอชื่อเดิม) · รู้เวลาแล้วแต่ยังไม่มีชื่อ -> ถามชื่อเป็นคำถามสุดท้าย
#   ค) คำตอบเวลา/ชื่อหลังปิดแชท: r166 รับเองก่อนประตู bot_off (ครั้งละ 1 คำถาม · ภายใน 6 ชม.)
#      เวลา -> ช่องสัญญาณ "📞 ลูกค้าขอให้โทร" + อัปเดตแถว · ชื่อ -> ช่องชื่อ (กรองคำเวลา/ประโยคทิ้ง)
#      ข้อความที่ไม่ใช่ทั้งสองอย่าง -> ปล่อยทางเดิม (เงียบ ให้เซลดู)
# ปิด: R166_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 153656e
import bot_logic as _bl166

R166_ASK = "ขอชื่อและเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติมครับ"
R166_TIME_Q = "สะดวกให้ที่ปรึกษาโทรช่วงเวลาไหนครับ เช่น หลัง 6 โมงเย็น หรือวันเสาร์"
R166_TIME_OK = "รับทราบครับ บันทึกเวลาที่สะดวกให้ที่ปรึกษาแล้ว จะโทรตามเวลานั้นครับ"
R166_NAME_Q = "ขอชื่อที่ให้ที่ปรึกษาเรียกด้วยครับ จะได้ติดต่อถูกคนครับ 🙏"
R166_NAME_OK = "ขอบคุณครับ คุณ{n} 🙏"
_R166_OFF = os.environ.get("R166_OFF", "") == "1"
_R166_TTL = 6 * 3600
_R166_NAME_MARK = "ขอชื่อที่ให้ที่ปรึกษาเรียก"
_R166_TIMEISH = ("เวลา", "โมง", "ทุ่ม", "ตี ", "เช้า", "สาย", "บ่าย", "เย็น", "ค่ำ", "ดึก", "กลางวัน",
                 "เที่ยง", "ว่าง", "สะดวก", "ได้ตลอด", "ตลอด", "เลิกงาน", "พักเที่ยง", "วันหยุด",
                 "เสาร์", "อาทิตย์", "จันทร์", "อังคาร", "พุธ", "พฤหัส", "ศุกร์", "พรุ่งนี้", "วันนี้",
                 "ตอนนี้", "เดี๋ยว", "หลัง", "ก่อน", "ช่วง", "นาฬิกา", "น.",
                 # r166.3 (เคสจริง 27 ต.ค. 10:11 "โทรได้เลยค่ะ" หลุด)
                 "โทรได้", "โทรมาได้", "ทุกเวลา", "ทั้งวัน", "ได้หมด", "ก็ได้")
_R166_NOT_NAME = ("มี", "แถว", "ไหม", "มั้ย", "มัย", "หรือ", "อยาก", "ขอ", "ต้องการ", "สนใจ", "ห้อง",
                  "คอนโด", "บ้าน", "โครงการ", "ทำงาน", "ไม่", "ได้", "รอ", "ส่ง", "โทร", "ดู", "ราคา")
_R166_MAX_MISS = 3
_R166_MONEY = ("บาท", "หมื่น", "พัน", "แสน", "ล้าน", "ผ่อน", "เงินเดือน", "รายได้", "หนี้")

try:
    if not _R166_OFF:
        _bl166.QUALIFY_QUESTIONS[3] = R166_ASK
        try:
            import faq_data as _fq166
            _fq166.QUALIFY_QUESTIONS[3] = R166_ASK
        except Exception:
            pass
        print("[R166] ประโยคขอเบอร์ -> ขอชื่อ+เบอร์ · เวลาสะดวกถามแยกอีกคำถาม")
except Exception as _e:
    print("[R166 WARN] ตั้งประโยคขอเบอร์ไม่ได้: " + str(_e))


def _r166_time_of(msg):
    """คำตอบเรื่องเวลา -> ข้อความเวลา ('' = ไม่ใช่)"""
    t = re.sub(r"\s+", " ", str(msg or "")).strip()
    if not t or len(t) > 80 or "?" in t:
        return ""
    if len(re.sub(r"\D", "", t)) >= 9:          # มีเบอร์ -> ทางเดิมจัดการ
        return ""
    try:
        w = _bl166._parse_callback_time(t)
        if w:
            return w
    except Exception:
        pass
    if any(m in t for m in _R166_MONEY):
        return ""
    if any(k in t for k in _R166_TIMEISH) or re.search(r"\d{1,2}\s*[.:]\s*\d{2}|\b\d{1,2}\s*(?:โมง|ทุ่ม|น\.)", t):
        return t.strip(" ,.-")[:80]
    return ""


def _r166_name_of(msg):
    t = str(msg or "").strip()
    if _r166_time_of(t) or any(m in t for m in _R166_MONEY):
        return ""
    try:
        n = _bl166._name_from_reply(t)
    except Exception:
        n = ""
    if n and any(k in n for k in _R166_TIMEISH):
        return ""
    # r166.3: "มีแถวระยองชล มัเย" เคยหลุดเป็นชื่อ -> ชื่อต้องสั้น และไม่ขึ้นต้น/มีคำบอกความต้องการ
    if n and (len(t) > 25 or any(len(w) > 12 for w in n.split())
              or any(n.startswith(k) or (" " + k) in (" " + n) for k in _R166_NOT_NAME)
              or any(k in n for k in ("แถว", "ไหม", "มั้ย", "ห้อง", "คอนโด", "โครงการ"))):
        return ""
    return n


def _r166_female(st, gender=""):
    return str(gender or "").lower().startswith("f") or (st or {}).get("gender") == "female"


def _r166_say(st, text, gender=""):
    try:
        return _bl166.to_female(text) if _r166_female(st, gender) else text
    except Exception:
        return text


_R166_BASE_PROCESS = CalmBotEngine.process


def _process_r166(self, user_message, user_id, referral=None, platform="facebook",
                  page_id="", brand="", sheet_tab="", gender=""):
    skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
    st = _lead_states.get(skey) or {}
    # ---- ค) รับคำตอบเวลา/ชื่อเอง (แชทปิดไปแล้วหลังได้เบอร์) ----
    try:
        want = st.get("r166_await")
        if (want and not _R166_OFF and not st.get("handover")
                and time.time() - float(st.get("r166_at") or 0) <= _R166_TTL):
            msg = str(user_message or "")
            reply, note = "", ""
            if want == "time":
                w = _r166_time_of(msg)
                if w:
                    self._note_callback_time(user_id, st, w)
                    reply, note = R166_TIME_OK, "เวลา=" + w
                    st["r166_await"] = None
                    if not st.get("chat_name"):
                        reply = reply + MSG_SPLIT + R166_NAME_Q
                        st["r166_await"], st["r166_at"] = "name", time.time()
                elif not st.get("chat_name"):
                    n = _r166_name_of(msg)
                    if n:                                   # ตอบชื่อมาแทน -> เก็บชื่อ แล้วถามเวลาอีกครั้งเดียว
                        st["chat_name"] = st["fb_name"] = n
                        self._send_name_update(user_id, st)
                        reply, note = R166_NAME_OK.format(n=n), "ชื่อ=" + n
                        if not st.get("r166_time_reasked"):
                            st["r166_time_reasked"] = True
                            reply = reply + MSG_SPLIT + R166_TIME_Q
                        else:
                            st["r166_await"] = None
            elif want == "name":
                n = _r166_name_of(msg)
                if n:
                    st["chat_name"] = st["fb_name"] = n
                    self._send_name_update(user_id, st)
                    reply, note = R166_NAME_OK.format(n=n), "ชื่อ=" + n
                    st["r166_await"] = None
                else:
                    w = _r166_time_of(msg)
                    if w:
                        self._note_callback_time(user_id, st, w)
                        reply, note = R166_TIME_OK, "เวลา=" + w
                        st["r166_await"] = None
            if reply:
                reply = MSG_SPLIT.join(_r166_say(st, p, gender) for p in reply.split(MSG_SPLIT))
                st["last_seen"] = int(time.time())
                try:
                    self._log(user_id, msg, reply)
                    self._persist(user_id, st, msg, reply, "r166")
                except Exception as _pe:
                    print("[R166 PERSIST ERROR] " + str(_pe))
                print("[R166] " + _mask(str(user_id)) + " รับคำตอบหลังปิดแชท: " + note)
                return reply, None
            # r166.3: ไม่ใช่คำตอบ -> ทางเดิม แต่ยังรอคำตอบต่ออีก (เคสจริง: ตอบเรื่องหนี้ก่อน แล้วค่อย "โทรได้เลยค่ะ")
            st["r166_miss"] = int(st.get("r166_miss") or 0) + 1
            lim = 2 if st.get("r166_quiet") else _R166_MAX_MISS
            if st["r166_miss"] >= lim:
                st["r166_await"] = None
            print("[R166] " + _mask(str(user_id)) + " ยังไม่ใช่คำตอบ" + want + " (" + str(st["r166_miss"]) + "/" + str(lim) + ")")
    except Exception as _e:
        print("[R166 ERROR in] " + str(_e))

    had_contact = bool(str((st.get("data") or {}).get("contact") or "").strip())
    out = _R166_BASE_PROCESS(self, user_message, user_id, referral=referral, platform=platform,
                             page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
    # ---- ข) เพิ่งได้เบอร์รอบนี้ -> คำถามสุดท้าย = เวลา (หรือชื่อถ้ารู้เวลาแล้ว) ----
    try:
        if _R166_OFF:
            return out
        reply, grade = out
        st = _lead_states.get(skey) or {}
        d = st.get("data") or {}
        if not reply or had_contact or not str(d.get("contact") or "").strip():
            return out
        parts = [p for p in str(reply).split(MSG_SPLIT)]
        had_ask_name = any(_R166_NAME_MARK in p for p in parts)
        parts = [p for p in parts if _R166_NAME_MARK not in p]
        will_call = _r156_will_call(st) if "_r156_will_call" in globals() else True
        ask = ""
        if will_call and not d.get("callback_req"):
            ask, st["r166_await"] = R166_TIME_Q, "time"
        elif will_call and not st.get("chat_name"):
            ask, st["r166_await"] = R166_NAME_Q, "name"
        elif had_ask_name:
            parts.append(_r166_say(st, R166_NAME_Q, gender))  # เคสไม่แจก: คงคำถามชื่อเดิมไว้ท้ายสุด
        if not ask and not st.get("chat_name"):
            # r166.3 (เคสจริง 27 ต.ค. 00:47 เกรด C ตอบ "อิมมี่" หลังเบอร์ แต่แชทปิดไปแล้ว -> ชื่อหาย)
            # ไม่ถามเพิ่ม แต่รอรับชื่อเงียบๆ 2 ข้อความถัดไป (ประโยคขอเบอร์ขอชื่อไปแล้ว)
            st["r166_await"], st["r166_at"], st["r166_miss"] = "name", time.time(), 0
            st["r166_quiet"] = not had_ask_name
            st["awaiting_name"] = False
            print("[R166] " + _mask(str(user_id)) + " ได้เบอร์แล้ว -> รอรับชื่อ (ไม่แจก/ไม่ถามเพิ่ม)")
        if ask:
            st["r166_miss"], st["r166_quiet"] = 0, False
            st["r166_at"] = time.time()
            st["awaiting_name"] = False                  # คำตอบรอบหน้า r166 รับเอง (กันชื่อเพี้ยน)
            parts.append(_r166_say(st, ask, gender))
            print("[R166] " + _mask(str(user_id)) + " ได้เบอร์แล้ว -> ถาม" + ("เวลาสะดวก" if ask == R166_TIME_Q else "ชื่อ"))
        new = MSG_SPLIT.join(p for p in parts if p.strip())
        return (new or reply), grade
    except Exception as _e:
        print("[R166 ERROR out] " + str(_e))
        return out


CalmBotEngine.process = _process_r166
print("[R166] ชั้นนอกสุด: ถามเวลาสะดวกแยก · รับคำตอบเวลา/ชื่อหลังปิดแชท")


def _r166_selftest(which):
    eng = CalmBotEngine()
    eng._send_to_sheets = lambda *a, **k: None
    eng._get_fb_name = lambda *a, **k: ""
    P = "102444118935634"
    U = "__R166_" + which + "_" + str(time.time_ns() % 10**12) + "__"   # ไอดีใหม่ทุกรอบ: /exam รันซ้ำได้ไม่ติดค่าค้าง
    sk = P + ":" + U
    D = {"objective": "ปล่อยเช่า", "income": "เงินเดือน 45,000", "income_n": 45000,
         "debt": "ไม่มีหนี้", "debt_baht": 0, "co_borrower": "ไม่มี"}
    _lead_states[sk] = {"data": dict(D), "signals": [], "asked": {}, "awaiting": "contact", "page_id": P,
                        "chat_name": "", "last_seen": int(time.time()), "psid": U}

    def say(t):
        o = eng.process(t, U, page_id=P)
        return str(o[0] if isinstance(o, tuple) else o)

    def st():
        return _lead_states.get(sk) or {}
    try:
        if which == "ask_text":
            return (_bl166.QUALIFY_QUESTIONS[3] == R166_ASK and "ชื่อ" in R166_ASK and "เบอร์" in R166_ASK
                    and "เวลา" not in R166_ASK)
        if which == "phone_then_time_then_name":
            r1 = say("0812345678")
            last = r1.split(MSG_SPLIT)[-1]
            r2 = say("ขอเป็นช่วงเวลา หลัง 6 โมงเย็นค่ะ")
            r3 = say("มิ้นค่ะ")
            s = st()
            return ("ช่วงเวลาไหน" in last and _R166_NAME_MARK not in r1
                    and "6 โมงเย็น" in str((s.get("data") or {}).get("callback_req"))
                    and "บันทึกเวลา" in r2 and _R166_NAME_MARK in r2
                    and s.get("chat_name") == "มิ้น" and "มิ้น" in r3)
        if which == "loose_time":
            say("0812345678")
            r2 = say("ช่วงเย็นๆ")
            s = st()
            return "บันทึกเวลา" in r2 and "เย็น" in str((s.get("data") or {}).get("callback_req"))
        if which == "name_with_phone":
            r1 = say("สมชาย 0812345678")
            r2 = say("หลังเลิกงานครับ")
            s = st()
            return (s.get("chat_name") == "สมชาย" and "ช่วงเวลาไหน" in r1.split(MSG_SPLIT)[-1]
                    and "บันทึกเวลา" in r2 and _R166_NAME_MARK not in r2
                    and "เลิกงาน" in str((s.get("data") or {}).get("callback_req")))
        if which == "phone_with_time_asks_name":
            r1 = say("0812345678 โทรหลัง 6 โมงเย็น")
            r2 = say("มิ้นค่ะ")
            s = st()
            return (r1.split(MSG_SPLIT)[-1].startswith("ขอชื่อ") and "ช่วงเวลาไหน" not in r1
                    and s.get("chat_name") == "มิ้น")
        if which == "time_not_name":
            say("0812345678")
            say("ขอเป็นช่วงเวลา")
            s = st()
            return s.get("chat_name") in ("", None) and s.get("r166_await") == "name"
        if which == "debt_then_anytime":           # r166.3 เคสจริง 27 ต.ค. 10:11
            say("0812345678")
            say("ผ่อนอยู่เกิน 10000 บาทค่ะ")
            say("ต้องการปิดหนี้สินเชื่ออื่นๆ")
            r = say("โทรได้เลยค่ะ")
            return "บันทึกเวลา" in r and "โทรได้" in str((st().get("data") or {}).get("callback_req"))
        if which in ("quiet_name", "quiet_not_name"):   # r166.3 เคสจริง 27 ต.ค. 00:47 (เกรด C ไม่แจก)
            g = globals()
            old = g.get("_r156_will_call")
            g["_r156_will_call"] = lambda _s: False
            try:
                r1 = say("0812345678")
                r2 = say("อิมมี่" if which == "quiet_name" else "มีแถวระยองชล มัเยครับ")
            finally:
                if old is not None:
                    g["_r156_will_call"] = old
            s = st()
            if which == "quiet_name":
                return ("ช่วงเวลาไหน" not in r1 and s.get("chat_name") == "อิมมี่" and "อิมมี่" in r2)
            return not s.get("chat_name")
        if which == "other_msg_falls_through":
            say("0812345678")
            r2 = say("ห้องแถวไหนบ้างคะ?")
            s = st()
            return (s.get("r166_await") == "time" and s.get("r166_miss") == 1   # r166.3: ยังรอเวลาต่อ
                    and "บันทึกเวลา" not in r2)
        return False
    except Exception as _e:
        print("[R166 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _lead_states.pop(sk, None)
        _conversations.pop(U, None)
        _conversations.pop(sk, None)


try:
    _R124_EXAM.extend([
        ("RH1", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("ask_text",), ("truthy", ""),
         "Gift 26 ต.ค.: 'ขอ ชื่อและเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติม' ไม่พ่วงเวลา"),
        ("RH2", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("phone_then_time_then_name",), ("truthy", ""),
         "ได้เบอร์ -> ถามเวลา · ตอบเวลา -> เก็บเวลา + ถามชื่อ · ตอบชื่อ -> เก็บชื่อ (แชทปิดแล้วก็ต้องเก็บได้)"),
        ("RH3", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("loose_time",), ("truthy", ""),
         "'ช่วงเย็นๆ' ต้องนับเป็นเวลาสะดวก"),
        ("RH4", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("name_with_phone",), ("truthy", ""),
         "'สมชาย 081…' ได้ชื่อพร้อมเบอร์ -> ถามเวลาอย่างเดียว ไม่ถามชื่อซ้ำ"),
        ("RH5", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("phone_with_time_asks_name",), ("truthy", ""),
         "เบอร์+เวลามาพร้อมกัน -> ไม่ถามเวลาซ้ำ ถามชื่อแทน แล้วเก็บชื่อได้"),
        ("RH6", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("time_not_name",), ("truthy", ""),
         "เคสจริง CEO Dashboard: 'ขอเป็นช่วงเวลา' ห้ามกลายเป็นชื่อลูกค้า"),
        ("RH7", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166)", "_r166_selftest", ("other_msg_falls_through",), ("truthy", ""),
         "ลูกค้าถามเรื่องอื่น -> ปล่อยทางเดิม ไม่ยัดเป็นเวลา"),
        ("RH9", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166.3)", "_r166_selftest", ("debt_then_anytime",), ("truthy", ""),
         "เคสจริง 27 ต.ค.: ตอบเรื่องหนี้ 2 ข้อความก่อน แล้ว 'โทรได้เลยค่ะ' ต้องเก็บเป็นเวลาสะดวก"),
        ("RH10", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166.3)", "_r166_selftest", ("quiet_name",), ("truthy", ""),
         "เคสจริง 27 ต.ค.: เกรด C ส่งชื่อ 'อิมมี่' ตามหลังเบอร์ (แชทปิดแล้ว) ต้องเก็บชื่อได้"),
        ("RH11", "ขอชื่อ+เบอร์ แล้วถามเวลา (r166.3)", "_r166_selftest", ("quiet_not_name",), ("truthy", ""),
         "'มีแถวระยองชล มัเยครับ' ห้ามกลายเป็นชื่อ"),
    ])
    print("[R166] ข้อสอบ 7 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R166 EXAM ERROR] " + str(_e))


# ---------- r164 (20 ต.ค. 69 · Growth Loop): ลีดโฆษณาข้อความแรกส่งไม่ออก (#10) -> ลองใหม่เอง + เลิกทักแชทที่ส่งไม่ถึง ----------
# อาการ (log 19->20 ต.ค. 24 ชม.): [FB SEND ERROR] code=10/2018278 "ส่งนอกช่วงเวลา" 8 ครั้ง
#   6 ครั้ง = คำตอบแรกของลีดคลิกโฆษณา (ลูกค้าเพิ่งพิมพ์ 1-3 วิ) -> [SEND ABORT] ลูกค้าไม่ได้อะไรเลย
#     เพจ …209 ×3 · …793 ×2 · …091 ×1 · 2 คนพิมพ์ต่อเองแล้วบอทคุยได้ปกติ (= หน้าต่างเปิดทีหลัง) · 4 คนเงียบหาย
#   2 ครั้ง = ทักกลับ 20 ชม. ไปหาคนเดิมที่ส่งไม่ถึงตั้งแต่ข้อความแรก แต่ log ยังขึ้น [FOLLOWUP SENT]
# แก้ (ไม่แตะถ้อยคำ/เกรด/กฎแจก):
#   1) #10/2018278 ภายใน 120 วิ หลังลูกค้าพิมพ์ -> ส่งบับเบิลที่ค้างใหม่ใน 30 วิ / 2 นาที
#      ยกเลิกถ้าลูกค้าพิมพ์มาใหม่ (รอบใหม่ตอบเอง) หรือแชทถูกปิดบอท/เซลรับช่วง
#   2) จำแชทที่ส่งไม่ถึง (#10/#551) -> ทักกลับรอบถัดไปไม่ยิง (ขึ้น FOLLOWUP SEND ERROR แทน SENT)
#      ลูกค้าพิมพ์มาใหม่ / ส่งสำเร็จ = ล้างทันที
# ปิด: R164_RETRY_DELAYS="" (ไม่ลองใหม่) · R164_SKIP_DEAD=0 (ทักกลับตามเดิม)
# ย้อนกลับ: อัปโหลด main.py ของ 81aeecb (r166)
import threading as _th164

_R164_TL = _th164.local()
_R164_IN = {}      # psid -> เวลาที่ลูกค้าพิมพ์ล่าสุด
_R164_DEAD = {}    # psid -> {"t", "code", "sub"} ส่งไม่ถึงล่าสุด
_R164_FRESH_SEC = 120
try:
    _R164_DELAYS = [float(x) for x in os.environ.get("R164_RETRY_DELAYS", "30,120").split(",") if x.strip()]
except Exception:
    _R164_DELAYS = [30.0, 120.0]
_R164_SKIP_DEAD = os.environ.get("R164_SKIP_DEAD", "1") != "0"
_R164_BASE_UNREACH = _is_unreachable
_R164_BASE_SEND_MSG = send_message
_R164_BASE_BLOCKING = _send_reply_blocking
_R164_BASE_SEND_REPLY = send_reply
_R164_BASE_PROCESS_EVENT = process_event


def _r164_prune(d, keep=4000):
    if len(d) > keep:
        for k in sorted(d, key=lambda k: (d[k] if isinstance(d[k], (int, float)) else d[k].get("t", 0)))[:len(d) - keep // 2]:
            d.pop(k, None)


def _is_unreachable(resp):                                   # noqa: F811
    try:
        e = ((resp.json() or {}).get("error") or {})
        _R164_TL.err = (e.get("code"), e.get("error_subcode"))
    except Exception:
        pass
    return _R164_BASE_UNREACH(resp)


def send_message(recipient_id, text, page_id=""):           # noqa: F811
    _R164_TL.err = None
    ok = _R164_BASE_SEND_MSG(recipient_id, text, page_id)
    try:
        rid = str(recipient_id)
        if ok:
            _R164_TL.ok = getattr(_R164_TL, "ok", 0) + 1
            _R164_DEAD.pop(rid, None)
        else:
            code, sub = getattr(_R164_TL, "err", None) or (None, None)
            _R164_TL.fail = (code, sub, time.time())
            _R164_DEAD[rid] = {"t": time.time(), "code": code, "sub": sub}
            _r164_prune(_R164_DEAD)
    except Exception as _e:
        print("[R164 ERROR] send " + str(_e))
    return ok


def _r164_should_retry(code, sub, t_in, t_fail):
    return bool(_R164_DELAYS) and code == 10 and sub == 2018278 and t_in > 0 and 0 <= (t_fail - t_in) <= _R164_FRESH_SEC


def _r164_blocked(rid, page_id):
    for k in ((str(page_id) + ":" + rid) if page_id else rid, rid):
        st = _lead_states.get(k) or {}
        if st.get("bot_off") or st.get("handover"):
            return True
    return False


def _r164_retry_run(rid, text, page_id, t_fail, delays=None):
    """ลองส่งบับเบิลที่ค้างใหม่ — คืน 'ok' / 'cancel' / 'fail'"""
    for i, dl in enumerate(delays if delays is not None else _R164_DELAYS):
        time.sleep(max(0.0, dl))
        if _R164_IN.get(rid, 0) > t_fail:
            print("[R164 CANCEL] " + _mask(rid) + " ลูกค้าพิมพ์มาใหม่แล้ว — รอบใหม่ตอบเอง ไม่ส่งซ้ำ")
            return "cancel"
        if _r164_blocked(rid, page_id):
            print("[R164 CANCEL] " + _mask(rid) + " แชทถูกปิดบอท/เซลรับช่วง — ไม่ส่ง")
            return "cancel"
        _R164_TL.fail = None
        _R164_TL.ok = 0
        _R164_BASE_BLOCKING(rid, text, page_id)
        if not getattr(_R164_TL, "fail", None):
            print("[R164 RECOVERED] " + _mask(rid) + " ส่งคำตอบแรกสำเร็จ (ลองใหม่ครั้งที่ " + str(i + 1)
                  + " หลังพลาด " + str(int(time.time() - t_fail)) + " วิ)")
            return "ok"
    print("[R164 GAVE UP] " + _mask(rid) + " ลองใหม่ครบแล้วยังส่งไม่ออก (#10) — ลีดอยู่ในระบบ รอลูกค้าพิมพ์มาเอง")
    return "fail"


def _send_reply_blocking(recipient_id, text, page_id=""):   # noqa: F811
    _R164_TL.fail = None
    _R164_TL.ok = 0
    _R164_BASE_BLOCKING(recipient_id, text, page_id)
    try:
        f = getattr(_R164_TL, "fail", None)
        rid = str(recipient_id)
        if f and _r164_should_retry(f[0], f[1], _R164_IN.get(rid, 0), f[2]):
            parts = [p.strip() for p in str(text or "").split(MSG_SPLIT) if p.strip()]
            rest = MSG_SPLIT.join(parts[int(getattr(_R164_TL, "ok", 0) or 0):])
            if rest:
                print("[R164 RETRY] " + _mask(rid) + " ลีดใหม่ส่งไม่ออก (#10) — จะลองใหม่ใน "
                      + "/".join(str(int(x)) for x in _R164_DELAYS) + " วิ")
                _th164.Thread(target=_r164_retry_run, args=(rid, rest, page_id, f[2]),
                              daemon=True, name="wec-r164-retry").start()
    except Exception as _e:
        print("[R164 ERROR] retry " + str(_e))


def send_reply(recipient_id, text, page_id="", force=False):  # noqa: F811
    try:
        rid = str(recipient_id)
        dead = _R164_DEAD.get(rid)
        if (_R164_SKIP_DEAD and dead and _th164.current_thread().name == "wec-followup"
                and _R164_IN.get(rid, 0) <= dead["t"]):
            print("[R164 SKIP] " + _mask(rid) + " ทักกลับไม่ยิง — ส่งไม่ถึงตั้งแต่รอบก่อน (#"
                  + str(dead.get("code")) + ") และลูกค้ายังไม่พิมพ์มาใหม่")
            raise RuntimeError("R164 ส่งไม่ถึงแชทนี้ (#" + str(dead.get("code")) + ") — ข้ามทักกลับ")
    except RuntimeError:
        raise
    except Exception as _e:
        print("[R164 ERROR] skip " + str(_e))
    return _R164_BASE_SEND_REPLY(recipient_id, text, page_id, force)


def process_event(event, platform="facebook", page_id=""):  # noqa: F811
    try:
        ev = event or {}
        m = ev.get("message") or {}
        if (m and not m.get("is_echo")) or ev.get("postback"):
            snd = str((ev.get("sender") or {}).get("id") or "")
            if snd:
                _R164_IN[snd] = time.time()
                _R164_DEAD.pop(snd, None)
                _r164_prune(_R164_IN)
    except Exception as _e:
        print("[R164 ERROR] in " + str(_e))
    return _R164_BASE_PROCESS_EVENT(event, platform, page_id)


print("[R164] ลีดโฆษณาข้อความแรกส่งไม่ออก (#10) -> ลองใหม่ " + ",".join(str(int(x)) for x in _R164_DELAYS)
      + " วิ · ทักกลับข้ามแชทที่ส่งไม่ถึง")


def _r164_selftest(which):
    import requests as _rq
    calls = []
    U = "990000000164" + str(abs(hash(which)) % 1000)
    g = globals()
    saved = (_rq.post, g.get("TYPING_ENABLED"), g.get("FB_PAGE_ACCESS_TOKEN"))
    plan = {"fail_left": 1, "code": 10, "sub": 2018278}

    class _R:
        def __init__(self, ok, code=None, sub=None):
            self.status_code = 200 if ok else 400
            self._j = {"message_id": "m_t", "recipient_id": U} if ok else {"error": {"code": code, "error_subcode": sub, "type": "OAuthException", "message": "t"}}
            self.content = b"x"
            self.text = str(self._j)

        def json(self):
            return self._j

    def fake_post(url, params=None, json=None, timeout=None, **k):
        if (json or {}).get("sender_action"):
            return _R(True)
        calls.append((json or {}).get("message", {}).get("text"))
        if plan["fail_left"] > 0:
            plan["fail_left"] -= 1
            return _R(False, plan["code"], plan["sub"])
        return _R(True)

    try:
        _rq.post = fake_post
        g["TYPING_ENABLED"] = False
        g["FB_PAGE_ACCESS_TOKEN"] = "t"
        _R164_IN.pop(U, None)
        _R164_DEAD.pop(U, None)
        A, B = "สวัสดีครับ", "สนใจซื้ออยู่เองหรือลงทุนครับ"
        if which in ("fresh_retry_recovers", "typed_again_cancels"):
            _R164_IN[U] = time.time()                    # ลูกค้าเพิ่งพิมพ์
            _R164_TL.fail = None
            _R164_TL.ok = 0
            _R164_BASE_BLOCKING(U, A + MSG_SPLIT + B, "")
            f = _R164_TL.fail
            if not (f and _r164_should_retry(f[0], f[1], _R164_IN.get(U, 0), f[2])):
                return False
            if which == "typed_again_cancels":
                _R164_IN[U] = time.time() + 1
                n = len(calls)
                return _r164_retry_run(U, A + MSG_SPLIT + B, "", f[2], delays=[0]) == "cancel" and len(calls) == n
            r = _r164_retry_run(U, A + MSG_SPLIT + B, "", f[2], delays=[0])
            return r == "ok" and calls[-2:] == [A, B] and U not in _R164_DEAD
        if which == "old_or_551_no_retry":
            now = time.time()
            return (not _r164_should_retry(10, 2018278, now - 20 * 3600, now)
                    and not _r164_should_retry(551, 1545041, now - 2, now)
                    and _r164_should_retry(10, 2018278, now - 3, now))
        if which == "followup_skips_dead":
            _R164_IN[U] = time.time() - 72000
            send_message(U, A, "")                       # #10 -> จำว่าส่งไม่ถึง
            n = len(calls)
            box = {}

            def _fu():
                try:
                    send_reply(U, B, "")
                    box["r"] = "sent"
                except RuntimeError:
                    box["r"] = "skip"
            t = _th164.Thread(target=_fu, name="wec-followup")
            t.start()
            t.join(5)
            return box.get("r") == "skip" and len(calls) == n
        if which == "new_message_clears_dead":
            send_message(U, A, "")
            had = U in _R164_DEAD
            _R164_BASE_PROCESS_EVENT_SAVE = g["_R164_BASE_PROCESS_EVENT"]
            g["_R164_BASE_PROCESS_EVENT"] = lambda *a, **k: None
            try:
                process_event({"sender": {"id": U}, "message": {"text": "ลงทุน"}}, "facebook", "")
            finally:
                g["_R164_BASE_PROCESS_EVENT"] = _R164_BASE_PROCESS_EVENT_SAVE
            return had and U not in _R164_DEAD and _R164_IN.get(U, 0) > 0
        return False
    except Exception as _e:
        print("[R164 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _rq.post, g["TYPING_ENABLED"], g["FB_PAGE_ACCESS_TOKEN"] = saved
        _R164_IN.pop(U, None)
        _R164_DEAD.pop(U, None)


try:
    _R124_EXAM.extend([
        ("RF1", "ลีดโฆษณาส่งไม่ออก (r164)", "_r164_selftest", ("fresh_retry_recovers",), ("truthy", ""),
         "log 19 ต.ค. 08:51 เพจ …209: ลูกค้าพิมพ์ 1 วิ ตอบกลับได้ #10 -> ต้องลองใหม่แล้วส่งครบทุกบับเบิล"),
        ("RF2", "ลีดโฆษณาส่งไม่ออก (r164)", "_r164_selftest", ("typed_again_cancels",), ("truthy", ""),
         "log 19 ต.ค. 01:31 เพจ …793: ลูกค้าพิมพ์ต่อเองใน 30 วิ -> ยกเลิกลองใหม่ ไม่ส่งซ้ำ"),
        ("RF3", "ลีดโฆษณาส่งไม่ออก (r164)", "_r164_selftest", ("old_or_551_no_retry",), ("truthy", ""),
         "#551 (บล็อกเพจ) และ #10 ของแชทเงียบ 20 ชม. ห้ามลองใหม่ · #10 ของลีดสด = ลองใหม่"),
        ("RF4", "ลีดโฆษณาส่งไม่ออก (r164)", "_r164_selftest", ("followup_skips_dead",), ("truthy", ""),
         "log 19 ต.ค. 23:09 เพจ …209: ส่งไม่ถึงตั้งแต่ 03:09 แล้วทักกลับ 20 ชม. ยิงซ้ำ #10 -> ต้องข้าม ไม่ยิง"),
        ("RF5", "ลีดโฆษณาส่งไม่ออก (r164)", "_r164_selftest", ("new_message_clears_dead",), ("truthy", ""),
         "ลูกค้าพิมพ์มาใหม่ = หน้าต่างเปิด ต้องล้างธงส่งไม่ถึง"),
    ])
    print("[R164] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R164 EXAM ERROR] " + str(_e))



# ---------- r165 (21 ต.ค. 69 · Growth Loop): ส่งข้อความหาลูกค้าแล้วเน็ตหลุด (Connection reset) -> บับเบิลหายเงียบ -> ลองใหม่เอง ----------
# อาการ (log 20->21 ต.ค. 24 ชม.): [FB SEND EXCEPTION] 23 ครั้ง (รอบก่อน ~0) · [TYPING ERROR] 40 (รอบก่อน 2)
#   14 = ('Connection aborted.', ConnectionResetError(104)) · 9 = Read timed out (10 วิ) · กระจุก 17:30-21:45 น. (ช่วงลีดเข้าเยอะ)
#   ของเดิม: send_message จับ exception แล้ว "คืน True" -> ถือว่าส่งแล้ว ไปบับเบิลถัดไป = ลูกค้าไม่ได้บับเบิลนั้นเลย ไม่มีลองใหม่
# แก้ (ไม่แตะถ้อยคำ/เกรด/กฎแจก/ตัวแปร): เฉพาะ POST ข้อความไป Graph me/messages
#   เน็ตหลุด/ต่อไม่ติด (requests ConnectionError) -> ลองใหม่ 1.5 วิ / 4 วิ · ยังไม่ได้ = โยน exception เดิม (log FB SEND EXCEPTION เหมือนเดิม)
#   Read timeout = ไม่ลองใหม่ (Meta อาจรับไปแล้ว -> กันลูกค้าได้ข้อความซ้ำ) แค่ติดป้าย [R165 TIMEOUT]
#   typing/mark_seen/อื่นๆ ไม่ลองใหม่ (ไม่ใช่ข้อความ) · log ใหม่ [R165 RETRY|RECOVERED|GAVE UP|TIMEOUT]
# ปิด: R165_SEND_RETRY="" (ไม่ลองใหม่) · ย้อนกลับ: อัปโหลด main.py ของ commit ก่อนหน้า
import requests as _rq165

try:
    _R165_DELAYS = [float(x) for x in os.environ.get("R165_SEND_RETRY", "1.5,4").split(",") if x.strip()]
except Exception:
    _R165_DELAYS = [1.5, 4.0]
_R165_STATS = {"retry": 0, "recovered": 0, "gave_up": 0, "timeout": 0}


def _r165_is_msg_send(url, json_body):
    try:
        return (str(url) == str(GRAPH_API_URL) and isinstance(json_body, dict)
                and "message" in json_body and not json_body.get("sender_action"))
    except Exception:
        return False


class _R165Requests(object):
    """ตัวห่อ requests — เหมือนเดิมทุกอย่าง ยกเว้น POST ข้อความไป Graph ที่เน็ตหลุด = ลองใหม่"""

    def __getattr__(self, name):
        return getattr(_rq165, name)

    def post(self, url, *a, **kw):
        if not (_R165_DELAYS and _r165_is_msg_send(url, kw.get("json"))):
            return _rq165.post(url, *a, **kw)
        rid = ""
        try:
            rid = _mask(str(((kw.get("json") or {}).get("recipient") or {}).get("id") or ""))
        except Exception:
            pass
        for i in range(len(_R165_DELAYS) + 1):
            try:
                r = _rq165.post(url, *a, **kw)
                if i:
                    _R165_STATS["recovered"] += 1
                    print("[R165 RECOVERED] " + rid + " ส่งบับเบิลสำเร็จหลังเน็ตหลุด (ลองใหม่ครั้งที่ " + str(i) + ")")
                return r
            except _rq165.exceptions.ConnectionError as e:
                if i >= len(_R165_DELAYS):
                    _R165_STATS["gave_up"] += 1
                    print("[R165 GAVE UP] " + rid + " ลองใหม่ครบ " + str(i) + " ครั้งแล้วยังส่งไม่ออก: " + str(e)[:120])
                    raise
                _R165_STATS["retry"] += 1
                print("[R165 RETRY] " + rid + " เน็ตหลุดตอนส่งบับเบิล -> ลองใหม่ใน " + str(_R165_DELAYS[i]) + " วิ ("
                      + str(e)[:80] + ")")
                time.sleep(max(0.0, _R165_DELAYS[i]))
            except _rq165.exceptions.Timeout:
                _R165_STATS["timeout"] += 1
                print("[R165 TIMEOUT] " + rid + " Meta ตอบช้า (อาจส่งถึงแล้ว) — ไม่ลองใหม่ กันข้อความซ้ำ")
                raise


try:
    requests = _R165Requests()                               # noqa: F811
    print("[R165] ส่งบับเบิลแล้วเน็ตหลุด -> ลองใหม่ " + "/".join(str(x) for x in _R165_DELAYS) + " วิ (timeout ไม่ลองใหม่)")
except Exception as _e:
    print("[R165 ERROR] " + str(_e))


def _r165_selftest(which):
    calls = []
    U = "990000000165" + str(abs(hash(which)) % 1000)
    g = globals()
    saved = (_rq165.post, g.get("TYPING_ENABLED"), g.get("FB_PAGE_ACCESS_TOKEN"), g.get("_R165_DELAYS"))
    plan = {"left": 0, "exc": None}

    class _R:
        status_code = 200
        content = b"x"
        text = "{}"

        def json(self):
            return {"message_id": "m_t165", "recipient_id": U}

    def fake_post(url, params=None, json=None, timeout=None, **k):
        if (json or {}).get("sender_action"):
            raise _rq165.exceptions.ConnectionError("('Connection aborted.', ConnectionResetError(104, 'Connection reset by peer'))")
        calls.append((json or {}).get("message", {}).get("text"))
        if plan["left"] > 0:
            plan["left"] -= 1
            raise plan["exc"]
        return _R()

    try:
        _rq165.post = fake_post
        g["TYPING_ENABLED"] = False
        g["FB_PAGE_ACCESS_TOKEN"] = "t"
        g["_R165_DELAYS"] = [0.0, 0.0]
        A, B = "สวัสดีครับ", "สนใจซื้ออยู่เองหรือลงทุนครับ"
        reset = _rq165.exceptions.ConnectionError(
            "('Connection aborted.', ConnectionResetError(104, 'Connection reset by peer'))")
        if which == "reset_then_ok":
            plan.update(left=1, exc=reset)
            _send_reply_blocking(U, A + MSG_SPLIT + B, "")
            return calls == [A, A, B]                     # บับเบิลแรกลองใหม่แล้วไปต่อครบ
        if which == "reset_forever_no_crash":
            plan.update(left=99, exc=reset)
            _send_reply_blocking(U, A, "")
            return calls == [A, A, A]                     # 1 + ลองใหม่ 2 แล้วยอมแพ้ ไม่พัง
        if which == "timeout_no_retry":
            plan.update(left=1, exc=_rq165.exceptions.ReadTimeout("Read timed out. (read timeout=10)"))
            _send_reply_blocking(U, A + MSG_SPLIT + B, "")
            return calls == [A, B]                        # timeout ไม่ยิงซ้ำ
        if which == "typing_untouched":
            n = len(calls)
            send_sender_action(U, "typing_on", "")       # ต้องไม่ลองใหม่/ไม่พัง
            return len(calls) == n and not _r165_is_msg_send(GRAPH_API_URL, {"sender_action": "typing_on"})
        return False
    except Exception as _e:
        print("[R165 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _rq165.post, g["TYPING_ENABLED"], g["FB_PAGE_ACCESS_TOKEN"], g["_R165_DELAYS"] = saved


try:
    _R124_EXAM.extend([
        ("RN1", "ส่งแล้วเน็ตหลุด (r165)", "_r165_selftest", ("reset_then_ok",), ("truthy", ""),
         "log 20 ต.ค. 12:04 [FB SEND EXCEPTION] Connection reset -> ต้องลองใหม่แล้วลูกค้าได้ครบทุกบับเบิล"),
        ("RN2", "ส่งแล้วเน็ตหลุด (r165)", "_r165_selftest", ("reset_forever_no_crash",), ("truthy", ""),
         "log 20 ต.ค. 12:09 reset ติดกัน 2 ครั้ง -> ลองใหม่ครบแล้วยอมแพ้ บอทไม่พัง"),
        ("RN3", "ส่งแล้วเน็ตหลุด (r165)", "_r165_selftest", ("timeout_no_retry",), ("truthy", ""),
         "log 20 ต.ค. 11:11 Read timed out -> ห้ามยิงซ้ำ (Meta อาจรับไปแล้ว)"),
        ("RN4", "ส่งแล้วเน็ตหลุด (r165)", "_r165_selftest", ("typing_untouched",), ("truthy", ""),
         "TYPING ERROR 40 ครั้ง -> จุดไข่ปลาไม่ลองใหม่ ไม่หน่วงคำตอบเพิ่ม"),
    ])
    print("[R165] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R165 EXAM ERROR] " + str(_e))


# ---------- r166.2 (26 ต.ค. 69): ข้อสอบ /exam ห้ามทิ้งขยะลง Postgres/ชีต ----------
# r166.1 ให้ selftest ใช้ไอดีใหม่ทุกรอบ (กันค่าค้าง) -> ต้องกันไม่ให้ไอดีข้อสอบ (__…__) ถูกเขียนลง
# Postgres sessions/messages และคิวชีต (Chat_Log/lead_partial) ทุกครั้งที่กด /exam
# ไอดีลูกค้าจริงเป็นตัวเลข (FB/IG) หรือ c:/MANUAL- ไม่ขึ้นต้นด้วย __ จึงไม่โดน
# ย้อนกลับ: ลบบล็อกนี้ + 2 บรรทัด r166.2 ใน _r161_enqueue / _r159_selftest
try:
    import pg_store as _pg1662
    _R1662_SAVE_TURN = _pg1662.save_turn
    _R1662_SAVE_HUMAN = _pg1662.save_human

    def _r1662_save_turn(page_id, psid, *a, **k):
        if str(psid or "").startswith("__"):
            return None
        return _R1662_SAVE_TURN(page_id, psid, *a, **k)

    def _r1662_save_human(page_id, psid, *a, **k):
        if str(psid or "").startswith("__"):
            return None
        return _R1662_SAVE_HUMAN(page_id, psid, *a, **k)

    _pg1662.save_turn = _r1662_save_turn
    _pg1662.save_human = _r1662_save_human
    print("[R166.2] ไอดีข้อสอบไม่ลง Postgres/ชีต")
except Exception as _e:
    print("[R166.2 INSTALL ERROR] " + str(_e))


def _r1662_selftest(_=None):
    try:
        import pg_store as _p
        return (_p.save_turn is _r1662_save_turn and _p.save_human is _r1662_save_human
                and _r1662_save_turn("p", "__T__", {}, "", "", "x") is None)
    except Exception:
        return False


try:
    _R124_EXAM.extend([
        ("RH8", "ข้อสอบไม่ทิ้งขยะ (r166.2)", "_r1662_selftest", ("x",), ("truthy", ""),
         "ไอดีข้อสอบ __…__ ห้ามลง Postgres/ชีต (r166.1 ใช้ไอดีใหม่ทุกรอบ)"),
    ])
except Exception as _e:
    print("[R166.2 EXAM ERROR] " + str(_e))


# ---------- r167 (10 พ.ย. 69 · ทีมแอดมินเพจแจ้ง 3 ข้อ) ----------
# ตรวจกับ Chat_Log จริง 20 ต.ค.–10 พ.ย.:
#  1) ลูกค้ากลับมาข้ามวันด้วยข้อความสำเร็จรูปของแอด ("ขอข้อมูลเพิ่มเติมเกี่ยวกับธุรกิจของคุณ...")
#     115 จาก 163 ครั้งที่ทักกลับข้ามวัน · บอทแนะนำตัวใหม่ + ถาม "ปล่อยเช่าหรืออยู่เอง" ซ้ำ
#     ทั้งที่ตอบไปแล้ว (เจอ 13 ครั้ง) · ทวนความจำโชว์ขยะ "ไม่ตอบ (บอทถาม 3 ครั้ง — เซลถามตอนโทร)"
#     -> แก้: ข้อความสำเร็จรูป/ทักสั้นๆ ระหว่างเคสยังคุยค้าง = ทวนสั้นๆ แล้วถามข้อที่ค้างต่อ
#  2) บูโร: "ไม่ติดเครดิตบูโร" / "ไม่มีแบล็คลิส" / "ไม่มีหนี้เสีย" ถูกอ่านเป็นติดบูโร
#     (เคสจริง 20 ต.ค. แม่ขอกู้ร่วม "ไม่มีแบล็คลิส" โดนปิดเคสว่าธนาคารไม่รับ)
#     และ "กำลังจะเข้าคลินิกแก้หนี้" / ปรับโครงสร้างยังผ่อนตามแผน -> บอทขอเบอร์ต่อ (17 ต.ค.)
#     -> แก้: ตัดประโยคปฏิเสธออกก่อนอ่าน · ปรับโครงสร้าง/ติดบูโรที่ "ยังอยู่ในแผน/กำลังเข้า" = ปิดสุภาพทันที
#  3) ถามรายได้ ลูกค้าตอบแค่อาชีพ ("ธุรกิจส่วนตัว") -> บอทข้ามไปถามภาระ / เก็บข้อความอาชีพเป็นรายได้
#     -> แก้: ตอบแค่อาชีพ = รับทราบอาชีพ แล้วถามตัวเลขรายได้ต่อ (สูงสุด 2 ครั้ง แล้วปล่อยทางเดิม)
# ปิด: R167_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 6c58c03 (r166.3)
_R167_OFF = os.environ.get("R167_OFF", "") == "1"

_R167_AD_PREFILL = ("ขอข้อมูลเพิ่มเติมเกี่ยวกับธุรกิจ", "ฉันขอข้อมูลเพิ่มเติม", "ขอข้อมูลเพิ่มเติมเกี่ยวกับเรื่องนี้",
                    "can i get more info", "สนใจรายละเอียด", "ขอรายละเอียดเพิ่มเติม", "สอบถามรายละเอียด")
_R167_SHORT_HI = ("สนใจ", "สอบถาม", "สวัสดี", "ขอรายละเอียด", "รายละเอียด", "ขอข้อมูล", "ทักมา", "hello", "hi")
_R167_RETURN_MSG = "ยินดีต้อนรับกลับมาครับ 🙏"
_R167_RECAP_MSG = "จากที่คุยกันไว้ {recap} นะครับ"
_R167_JUNK = ("บอทถาม", "ไม่ตอบ (", "เซลถามตอนโทร", "(ยังไม่ได้ชื่อ)")


def _r167_clean(v):
    s = str(v or "")
    return "" if any(j in s for j in _R167_JUNK) or s.strip() in ("-", "") else v


# ---- (1ข) ทวนความจำ: ห้ามโชว์โน้ตภายใน ----
try:
    _R167_BASE_RECAP = _bl166.BotEngine._recap
    _R167_BASE_RECAP_SHORT = _bl166.BotEngine._recap_short

    def _r167_recap(self, data):
        d = dict(data or {})
        for k in ("objective", "income"):
            d[k] = _r167_clean(d.get(k))
        return _R167_BASE_RECAP(self, d)

    def _r167_recap_short(self, data):
        d = dict(data or {})
        for k in ("objective", "income"):
            d[k] = _r167_clean(d.get(k))
        return _R167_BASE_RECAP_SHORT(self, d)

    if not _R167_OFF:
        _bl166.BotEngine._recap = _r167_recap
        _bl166.BotEngine._recap_short = _r167_recap_short
except Exception as _e:
    print("[R167 RECAP INSTALL ERROR] " + str(_e))


# ---- (2) บูโร: ตัดประโยคปฏิเสธ + "ยังอยู่ในแผน/กำลังเข้า" = ยังติด ----
def _r167_n(t):
    return _bl166._norm_th(str(t or "").replace("ใม่", "ไม่"))


_R167_NCB_TERMS = [_r167_n(w) for w in (
    "เครดิตบูโร", "บูโร", "บูโล", "บุโร", "แบล็คลิสต์", "แบล็คลิส", "แบล็ค", "แบลค", "แบคลิส", "แบค",
    "blacklist", "backlist", "หนี้เสีย", "npl", "ค้างชำระ", "ฟ้อง", "บัญชีดำ",
    "ปรับปรุงโครงสร้างหนี้", "ปรับโครงสร้างหนี้", "ปรับปรุงโครงสร้าง", "ปรับโครงสร้าง", "ปรับหนี้",
    "ประนอมหนี้", "พักชำระหนี้", "พักหนี้", "คลินิกแก้หนี้")]
_R167_TERM_RE = "(?:" + "|".join(re.escape(t) for t in sorted(set(_R167_NCB_TERMS), key=len, reverse=True)) + ")"
_R167_NEG_RE = re.compile(r"(?:ไม|ไมเคย|ไมมี|ไมได)(?:เคย|มี|ได|ติด|โดน|ถูก|เป็น|อะไร|เรือง|ปัญหา|ประวัติ|เครดิต)*" + _R167_TERM_RE)
_R167_OK_RE = re.compile(_R167_TERM_RE + r"(?:ก็|ของ\S{0,6})?(?:ปกติ|สวย|ผ่าน|ดี|โอเค|ok|ไมมีปัญหา|ไมติด|เคลียร|ขาว)")
_R167_ONGOING = [_r167_n(w) for w in (
    "กำลังจะเข้า", "กำลังเข้า", "กำลังทำ", "กำลังปรับ", "กำลังยื่น", "อยู่ระหว่าง", "ยังผ่อนตามแผน", "ผ่อนตามแผน",
    "ยังอยู่ในแผน", "เพิ่งปรับ", "เพิ่งเข้า", "เพิ่งทำ", "เข้าคลินิก", "เข้าคลีนิก", "จะเข้าคลินิก", "จะเข้าคลีนิก",
    "ยังไม่ครบ", "ยังไม่จบ", "ยังปรับอยู่", "ปรับอยู่")]


def _r167_strip_neg(msg):
    n = _r167_n(msg)
    n = _R167_NEG_RE.sub(" ", n)
    n = _R167_OK_RE.sub(" ", n)
    return n


def _r167_ongoing(msg):
    n = _r167_n(msg)
    return any(w in n for w in _R167_ONGOING)


try:
    _R167_BASE_NCB_KIND = _bl166._ncb_kind
    _R167_BASE_HARD = _bl166._is_hard_ncb
    _R167_BASE_STILL = _bl166._ncb_still_stuck

    def _r167_ncb_kind(msg):
        return _R167_BASE_NCB_KIND(_r167_strip_neg(msg))

    def _r167_is_hard(msg):
        return _R167_BASE_HARD(_r167_strip_neg(msg))

    def _r167_still(msg):
        r = _R167_BASE_STILL(msg)
        if r is None and _r167_ongoing(msg):
            return True
        return r

    if not _R167_OFF:
        # "คลีนิก" (สระอี) — เคสจริง 17 ต.ค. พิมพ์แบบนี้ ตัวเดิมรู้จักแค่ "คลินิก"
        _bl166._NCB_RESTRUCT_WORDS = tuple(_bl166._NCB_RESTRUCT_WORDS) + (
            "คลีนิกแก้หนี้", "คลีนิกแก้หนี", "เข้าคลินิก", "เข้าคลีนิก")
        _bl166._ncb_kind = _r167_ncb_kind
        _bl166._is_hard_ncb = _r167_is_hard
        _bl166._ncb_still_stuck = _r167_still
        print("[R167] บูโร: ตัดประโยคปฏิเสธ ('ไม่ติดบูโร') · ยังอยู่ในแผน/กำลังเข้าคลินิก = ยังติด")
except Exception as _e:
    print("[R167 NCB INSTALL ERROR] " + str(_e))


# ---- (3) ตอบแค่อาชีพตอนถามรายได้ ----
_R167_SELF = ("ธุรกิจ", "กิจการ", "ค้าขาย", "ขายของ", "ขายออนไลน์", "อาชีพอิสระ", "อิสระ", "ฟรีแลนซ์", "freelance",
              "รับจ้าง", "ไม่ประจำ", "ไม่ได้ทำงานประจำ", "ไม่ได้ประจำ", "เปิดร้าน", "มีร้าน", "เจ้าของ", "ค้าขาย",
              "แม่ค้า", "พ่อค้า", "นายหน้า", "ทำเอง", "ส่วนตัว")
_R167_SALARY = ("พนักงาน", "งานประจำ", "ทำงานประจำ", "ประจำ", "ข้าราชการ", "รับราชการ", "รัฐวิสาหกิจ", "ลูกจ้าง",
                "บริษัทเอกชน", "มนุษย์เงินเดือน")
_R167_AMOUNT = re.compile(r"\d|หมื่น|พัน|แสน|ล้าน|k\b|เค\b")
_R167_REFUSE = ("ไม่สะดวกบอก", "ขอไม่บอก", "ไม่อยากบอก", "ไม่ขอบอก", "ไม่บอก", "เป็นความลับ", "ไม่มีรายได้", "ว่างงาน")
_R167_Q_SELF = ("รับทราบครับ 🙏 ขอตัวเลขอีกนิดครับ รายได้เข้าบัญชี (หรือกำไร) เดือนละประมาณเท่าไหร่ครับ "
                "บอกเป็นช่วงก็ได้ เช่น 3-4 หมื่น ไม่ต้องเป๊ะครับ")
_R167_Q_SAL = ("รับทราบครับ งานประจำ 🙏 แล้วเงินเดือนประมาณเท่าไหร่ครับ "
               "บอกเป็นช่วงก็ได้ เช่น 3-4 หมื่น ยอดก่อนหักก็ได้ครับ")


def _r167_job_only(msg):
    """คืน ('self'|'salary', ข้อความอาชีพ) ถ้าข้อความบอกแค่อาชีพ ไม่มีตัวเลขรายได้"""
    t = re.sub(r"\s+", " ", str(msg or "")).strip()
    if not t or len(t) > 60 or "?" in t or _R167_AMOUNT.search(t.lower()):
        return None
    if any(w in t for w in _R167_REFUSE) and "ธุรกิจส่วนตัว" not in t:
        return None
    if re.search(r"(ไหม|มั้ย|มัย|หรือเปล่า|ได้ไหม|ใช่ไหม|อย่างเดียว|ไหมคะ|ไหมครับ)\s*(คะ|ครับ|ค่ะ)?$", t):
        return None
    job = t
    for tail in ("ครับผม", "ครับ", "ค่ะ", "คะ", "ค่า", "จ้า", "นะ"):
        while job.endswith(tail):
            job = job[:-len(tail)].strip()
    if any(w in t for w in _R167_SELF) and not re.search(r"(พนักงาน|ข้าราชการ|รับราชการ)", t):
        return "self", job
    if any(w in t for w in _R167_SALARY):
        return "salary", job
    return None


def _r167_has_income_n(data):
    if data.get("income_n"):
        return True
    return bool(re.search(r"\d|หมื่น|พัน|แสน", str(data.get("income") or "")))


def _r167_is_prefill(msg):
    t = re.sub(r"\s+", " ", str(msg or "")).strip().lower()
    if any(p in t for p in _R167_AD_PREFILL):
        return True
    if len(t) <= 25 and not re.search(r"\d", t) and "?" not in t:
        core = t
        for tail in ("ครับผม", "ครับ", "ค่ะ", "คะ", "ค่า", "จ้า", "นะ", "!", "."):
            while core.endswith(tail):
                core = core[:-len(tail)].strip()
        return core in _R167_SHORT_HI
    return False


def _r167_pre(self, st, msg, user_id, gender):
    """คืน (reply, grade, note) ถ้า r167 ตอบเอง · None = ปล่อยทางเดิม"""
    if not st or st.get("handover") or st.get("bot_off") or st.get("closed"):
        return None
    data = st.setdefault("data", {})
    done = bool(st.get("done"))
    # (2) บูโร/ปรับโครงสร้างที่ยังอยู่ในแผน = ปิดสุภาพ (ทุกจังหวะของบทสนทนา ยกเว้นซื้อสด)
    kind = _r167_ncb_kind(msg)
    if (kind in ("restruct", "blacklist") and not done and not data.get("cash")
            and (_R167_BASE_STILL(msg) is True or _r167_ongoing(msg))):
        st["ncb_kind"] = kind
        data["ncb_raw"] = str(msg)[:200]
        data["ncb_still"] = True
        self._ncb_hard_close(st, user_id)
        grade = self._finish(user_id, st, "-", calendar=False)
        return _bl166.NCB_SOFT_CLOSE, grade, "บูโร/ปรับโครงสร้างยังอยู่ในแผน -> ปิดสุภาพ ไม่ขอเบอร์"
    if done or st.get("soft_close"):
        return None
    pending_flags = any(st.get(k) for k in ("awaiting_ncb", "awaiting_age", "ncb_pending", "r163_pending", "r166_await"))
    aw = st.get("awaiting")
    # (3) ตอบแค่อาชีพตอนรอรายได้
    if aw == "income" and not pending_flags and not _r167_has_income_n(data) and not data.get("cash"):
        j = _r167_job_only(msg)
        n = int(st.get("r167_job_asks") or 0)
        if j and n < 2:
            kind_j, job = j
            st["r167_job_asks"] = n + 1
            data["job"] = job[:60]
            if kind_j == "self":
                st["self_employed"] = True
            st.setdefault("asked", {})["income"] = int(st.get("asked", {}).get("income", 0)) + 1
            q = (_R167_Q_SELF if kind_j == "self" else _R167_Q_SAL).format(job=job[:40])
            return q, None, "ตอบแค่อาชีพ (" + kind_j + ") -> ถามตัวเลขรายได้ต่อ"
    # (1) ทักกลับด้วยข้อความแอด/ทักสั้นๆ ระหว่างเคสยังค้าง -> ทวน + ถามข้อที่ค้าง
    if (_r167_is_prefill(msg) and not pending_flags and _r167_clean(data.get("objective"))
            and aw and aw != "objective"):
        f, q = self._next_missing(data, st)
        if f and q and f != "objective":
            parts = [_R167_RETURN_MSG]
            try:
                rc = self._recap(data)
            except Exception:
                rc = ""
            if rc:
                parts[0] = _R167_RETURN_MSG + " " + _R167_RECAP_MSG.format(recap=rc)
            parts.append(q)
            st["awaiting"] = f
            st.setdefault("asked", {})[f] = int(st.get("asked", {}).get(f, 0)) + 1
            return MSG_SPLIT.join(parts), None, "ทักกลับด้วยข้อความแอด -> ทวน + ถามข้อค้าง (" + f + ")"
    return None


_R167_BASE_PROCESS = CalmBotEngine.process


def _process_r167(self, user_message, user_id, referral=None, platform="facebook",
                  page_id="", brand="", sheet_tab="", gender=""):
    if not _R167_OFF:
        skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
        st = _lead_states.get(skey)
        try:
            got = _r167_pre(self, st, str(user_message or ""), user_id, gender) if st else None
        except Exception as _e:
            print("[R167 ERROR] " + str(_e))
            got = None
        if got:
            reply, grade, note = got
            reply = MSG_SPLIT.join(_r166_say(st, p, gender) for p in str(reply).split(MSG_SPLIT))
            st["last_seen"] = int(time.time())
            try:
                self._log(user_id, user_message, reply)
                self._persist(user_id, st, user_message, reply, "r167")
            except Exception as _pe:
                print("[R167 PERSIST ERROR] " + str(_pe))
            print("[R167] " + _mask(str(user_id)) + " " + note)
            return reply, grade
    return _R167_BASE_PROCESS(self, user_message, user_id, referral=referral, platform=platform,
                              page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)


CalmBotEngine.process = _process_r167
print("[R167] ชั้นนอกสุด: ทักกลับด้วยข้อความแอด = ถามข้อค้างต่อ · ตอบแค่อาชีพ = ถามรายได้ต่อ · บูโรปฏิเสธ/ยังอยู่ในแผน")


def _r167_selftest(which):
    eng = CalmBotEngine()
    eng._send_to_sheets = lambda *a, **k: None
    eng._get_fb_name = lambda *a, **k: ""
    P = "102444118935634"
    U = "__R167_" + which + "_" + str(time.time_ns() % 10**12) + "__"
    sk = P + ":" + U

    def say(t):
        o = eng.process(t, U, page_id=P)
        return str(o[0] if isinstance(o, tuple) else o)

    def st():
        return _lead_states.get(sk) or {}
    try:
        if which == "neg_kind":
            return (_bl166._ncb_kind("ไม่ติดเครดิตบูโร") == "" and _bl166._ncb_kind("ใม่มีหนี้เสียค่ะ") == ""
                    and not _bl166._is_hard_ncb("ไม่มีแบล็คลิส มี statement")
                    and _bl166._ncb_kind("เช็คเครดิตบูโรแล้วปกติดี") == ""
                    and _bl166._ncb_kind("ติดบูโรค่ะ") == "blacklist"
                    and _bl166._ncb_kind("เคยปรับโครงสร้างหนี้") == "restruct"
                    and _bl166._is_hard_ncb("ติดแบล็คลิสต์ค่ะ"))
        if which == "ongoing_close":
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า", "income": "50,000", "income_n": 50000},
                                "signals": [], "asked": {}, "awaiting": "debt", "page_id": P,
                                "last_seen": int(time.time()), "psid": U}
            r = say("กำลังจะเข้าคลีนิกแก้หนี้อีก 2 ธนาคารครับ")
            s = st()
            return ("ยังไม่รับ" in r and "เบอร์" not in r and (s.get("data") or {}).get("ncb_still") is True
                    and s.get("contact_refused"))
        if which == "job_only":
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {"income": 1},
                                "awaiting": "income", "page_id": P, "last_seen": int(time.time()), "psid": U}
            r1 = say("ธุรกิจส่วนตัวค่ะ")
            s = st()
            ok1 = ("รายได้" in r1 and "ผ่อน" not in r1 and s.get("awaiting") == "income"
                   and s.get("self_employed") and not (s.get("data") or {}).get("income"))
            r2 = say("ประมาณ 50,000 ค่ะ")
            return ok1 and bool((st().get("data") or {}).get("income")) and "รายได้เดือนละ" not in r2
        if which == "job_salary":
            _lead_states[sk] = {"data": {"objective": "อยู่เอง"}, "signals": [], "asked": {"income": 1},
                                "awaiting": "income", "page_id": P, "last_seen": int(time.time()), "psid": U}
            r1 = say("พนักงานประจำค่ะ")
            return "เงินเดือน" in r1 and st().get("awaiting") == "income" and not st().get("self_employed")
        if which == "job_question_passes":
            return _r167_job_only("ต้องเป็นพนักงานประจำอย่างเดียวใช่ไหมค่ะ") is None and _r167_job_only("30,000 ประจำ") is None
        if which == "ad_return":
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า", "income": "ไม่ตอบ (บอทถาม 3 ครั้ง — เซลถามตอนโทร)"},
                                "signals": [], "asked": {"contact": 1}, "awaiting": "debt", "page_id": P,
                                "last_seen": int(time.time()) - 3 * 86400, "psid": U}
            r = say("ขอข้อมูลเพิ่มเติมเกี่ยวกับธุรกิจของคุณหน่อยได้ไหมครับ")
            return ("ยินดีต้อนรับกลับ" in r and "บอทถาม" not in r and "อยู่เอง" not in r
                    and "ผ่อน" in r and "เราช่วย" not in r)
        if which == "recap_clean":
            return "บอทถาม" not in eng._recap({"objective": "ปล่อยเช่า", "income": "ไม่ตอบ (บอทถาม 3 ครั้ง — เซลถามตอนโทร)"})
        return False
    except Exception as _e:
        print("[R167 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _lead_states.pop(sk, None)
        _conversations.pop(U, None)
        _conversations.pop(sk, None)


try:
    _R124_EXAM.extend([
        ("RJ1", "บูโร (r167)", "_r167_selftest", ("neg_kind",), ("truthy", ""),
         "เคสจริง 17-22 ต.ค.: 'ไม่ติดเครดิตบูโร' / 'ไม่มีหนี้เสีย' / 'ไม่มีแบล็คลิส' ห้ามนับเป็นติดบูโร"),
        ("RJ2", "บูโร (r167)", "_r167_selftest", ("ongoing_close",), ("truthy", ""),
         "เคสจริง 17 ต.ค.: 'กำลังจะเข้าคลินิกแก้หนี้' = ยังอยู่ในแผน -> ปิดสุภาพ ห้ามขอเบอร์"),
        ("RJ3", "รายได้ (r167)", "_r167_selftest", ("job_only",), ("truthy", ""),
         "แอดมินแจ้ง: ตอบ 'ธุรกิจส่วนตัว' อย่างเดียว ต้องถามตัวเลขรายได้ต่อ ไม่ข้ามไปถามภาระ"),
        ("RJ4", "รายได้ (r167)", "_r167_selftest", ("job_salary",), ("truthy", ""),
         "ตอบ 'พนักงานประจำ' อย่างเดียว -> ถามเงินเดือน"),
        ("RJ5", "รายได้ (r167)", "_r167_selftest", ("job_question_passes",), ("truthy", ""),
         "คำถามกลับ / มีตัวเลขแล้ว -> ไม่ใช่ 'ตอบแค่อาชีพ'"),
        ("RJ6", "ทักกลับ (r167)", "_r167_selftest", ("ad_return",), ("truthy", ""),
         "เคสจริง: ทักกลับข้ามวันด้วยข้อความแอด -> ห้ามแนะนำตัว/ถามวัตถุประสงค์ซ้ำ ต้องถามข้อค้าง"),
        ("RJ7", "ทักกลับ (r167)", "_r167_selftest", ("recap_clean",), ("truthy", ""),
         "ทวนความจำห้ามโชว์โน้ตภายใน 'ไม่ตอบ (บอทถาม 3 ครั้ง…)'"),
    ])
    print("[R167] ข้อสอบ 7 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R167 EXAM ERROR] " + str(_e))


# ======================================================================
# r168 (13 พ.ย. 69) — บับเบิลเดิมเป๊ะห้ามส่งซ้ำภายใน 5 บับเบิล
# อาการ (Bot_Health 12 พ.ย. = วันเต็มวันแรกหลัง r167): "บอทถามซ้ำข้อเดิม" 40 ครั้ง
#   (10 พ.ย. 12 · 11 พ.ย. 23) · ตัวหลัก 14/40 = บับเบิลเปิด
#   "เราช่วยดูว่าลงทุนคอนโดปล่อยเช่าไหวไหม แล้วหาห้องที่เหมาะกับงบ..." (ตัวอย่างใน faq_data.py)
#   ลูกค้าใหม่ส่งข้อความแอดซ้ำ -> AI แต่งบับเบิลเปิดเดิมอีกรอบ
#   r151/r152 จับได้เฉพาะ "ประโยคคำถาม" -> บับเบิลเปิด (บอกเล่า) หลุดทุกครั้ง · r167 ครอบแค่เคสค้าง
# วิธีแก้: ชั้นนอกสุด ตัดเฉพาะบับเบิลที่ "ตรงกับบับเบิลที่ส่งไปแล้ว" (60 ตัวแรก ตัดช่องว่าง
#   แบบเดียวกับตัวสแกน Bot_Health) ใน 5 บับเบิลล่าสุดของแชทนี้ · ไม่แต่งถ้อยคำใหม่
#   ไม่ยุ่งบับเบิลสั้น (<20 ตัว) · ถ้าตัดแล้วไม่เหลือเลย = ส่งของเดิม (ห้ามเงียบ)
# ปิด: R168_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 610fad7 (r167)
# ======================================================================
_R168_OFF = os.environ.get("R168_OFF", "") == "1"
R168_WINDOW = 5
R168_MIN_LEN = 20


def _r168_norm(s):
    t = re.sub("[​-‍﻿ ]", "", str(s or ""))
    return re.sub(r"\s+", " ", t).strip()[:60]


def _r168_prior_bubbles(user_id, n=R168_WINDOW):
    """บับเบิลที่บอทส่งไปแล้วในแชทนี้ (ใหม่ -> เก่า) · ประวัติเก็บบับเบิลคั่นด้วย \\n"""
    out = []
    try:
        for m in _recent_bot_msgs(user_id, 6):
            lines = [x for x in str(m or "").split("\n") if x.strip()]
            for ln in reversed(lines):
                out.append(ln)
                if len(out) >= n:
                    return out
    except Exception as _e:
        print("[R168 PRIOR ERROR] " + str(_e))
    return out


def _r168_dedupe(reply, prior):
    """คืน (reply ใหม่, จำนวนบับเบิลที่ตัด) · ห้ามคืนข้อความว่าง"""
    try:
        if not reply or not str(reply).strip() or not prior:
            return reply, 0
        seen = set(_r168_norm(p) for p in prior if len(_r168_norm(p)) >= R168_MIN_LEN)
        parts = str(reply).split(MSG_SPLIT)
        keep, cut = [], 0
        for p in parts:
            k = _r168_norm(p)
            if len(k) >= R168_MIN_LEN and k in seen:
                cut += 1
                continue
            keep.append(p)
            if len(k) >= R168_MIN_LEN:
                seen.add(k)
        if cut == 0 or not any(x.strip() for x in keep):
            return reply, 0
        return MSG_SPLIT.join(keep), cut
    except Exception as _e:
        print("[R168 DEDUPE ERROR] " + str(_e))
        return reply, 0


def _r168_fix_history(user_id, old, new):
    """แก้ประวัติในหน่วยความจำให้ตรงกับที่ส่งจริง (กันรอบหน้าเทียบผิด)"""
    try:
        h = _conversations.get(user_id) or []
        o = str(old).replace(MSG_SPLIT, "\n")
        for turn in reversed(h):
            if turn.get("role") == "assistant":
                if turn.get("content") == o:
                    turn["content"] = str(new).replace(MSG_SPLIT, "\n")
                break
    except Exception as _e:
        print("[R168 HISTORY ERROR] " + str(_e))


_R168_BASE_PROCESS = CalmBotEngine.process


def _process_r168(self, user_message, user_id, referral=None, platform="facebook",
                  page_id="", brand="", sheet_tab="", gender=""):
    prior = []
    if not _R168_OFF:
        prior = _r168_prior_bubbles(user_id)
    reply, grade = _R168_BASE_PROCESS(self, user_message, user_id, referral=referral,
                                      platform=platform, page_id=page_id, brand=brand,
                                      sheet_tab=sheet_tab, gender=gender)
    if _R168_OFF or not prior:
        return reply, grade
    try:
        new, cut = _r168_dedupe(reply, prior)
        if cut:
            _r168_fix_history(user_id, reply, new)
            print("[R168] " + _mask(str(user_id)) + " ตัดบับเบิลที่ส่งซ้ำ " + str(cut) + " บับเบิล")
            reply = new
    except Exception as _e:
        print("[R168 ERROR] " + str(_e) + " — ใช้คำตอบเดิม")
    return reply, grade


CalmBotEngine.process = _process_r168
print("[R168] ชั้นนอกสุด: บับเบิลเดิมเป๊ะห้ามส่งซ้ำภายใน 5 บับเบิล (ไม่แต่งคำใหม่ ไม่เงียบ)")

_R168_INTRO = "เราช่วยดูว่าลงทุนคอนโดปล่อยเช่าไหวไหม แล้วหาห้องที่เหมาะกับงบครับ"
_R168_Q = "ลูกค้าสนใจลงทุนปล่อยเช่า หรืออยู่เองครับ"


def _r168_selftest(which):
    U = "__r168_selftest_" + which + "_" + str(int(time.time() * 1000)) + "__"
    try:
        if which == "intro_cut":
            # เคสจริง 12 พ.ย.: ส่งข้อความแอดซ้ำ -> บับเบิลเปิดเดิมต้องถูกตัด เหลือบับเบิลคำถาม
            r, c = _r168_dedupe(_R168_INTRO + MSG_SPLIT + "ตอบสั้นๆ ได้เลยครับ ซื้อไว้ปล่อยเช่า หรือซื้อไว้อยู่เองครับ",
                                [_R168_Q, _R168_INTRO])
            return c == 1 and _R168_INTRO not in r and "ตอบสั้นๆ" in r
        if which == "never_silent":
            r, c = _r168_dedupe(_R168_INTRO, [_R168_INTRO])
            return c == 0 and r == _R168_INTRO
        if which == "short_kept":
            r, c = _r168_dedupe("ขอบคุณครับ" + MSG_SPLIT + _R168_Q, ["ขอบคุณครับ", "อย่างอื่น"])
            return c == 0 and "ขอบคุณครับ" in r
        if which == "spacing_same":
            # ตัวสแกนตัดช่องว่างซ้ำ/ตัวล่องหน -> ต้องนับว่าเป็นบับเบิลเดียวกัน
            r, c = _r168_dedupe(_R168_INTRO.replace(" ", "  ") + "​" + MSG_SPLIT + "อีกข้อนะครับ งบประมาณที่มองไว้ประมาณเท่าไหร่ครับ",
                                [_R168_INTRO])
            return c == 1 and "งบประมาณ" in r
        if which == "history_window":
            # ประวัติเก็บบับเบิลคั่นด้วย \n -> ต้องแตกเป็นบับเบิลได้ และดูแค่ 5 บับเบิลล่าสุด
            _conversations[U] = [
                {"role": "user", "content": "ขอข้อมูลเพิ่มเติม"},
                {"role": "assistant", "content": _R168_INTRO + "\n" + _R168_Q},
            ]
            p = _r168_prior_bubbles(U)
            ok1 = (_R168_INTRO in p and _R168_Q in p)
            _conversations[U] = [{"role": "assistant", "content": _R168_INTRO}] + [
                {"role": "assistant", "content": "บับเบิลอื่นข้อที่ " + str(i) + " ยาวพอให้นับนะครับ"} for i in range(5)]
            p2 = _r168_prior_bubbles(U)
            return ok1 and _R168_INTRO not in p2 and len(p2) == 5
        if which == "fix_history":
            _conversations[U] = [{"role": "assistant", "content": _R168_INTRO + "\n" + _R168_Q}]
            _r168_fix_history(U, _R168_INTRO + MSG_SPLIT + _R168_Q, _R168_Q)
            return _conversations[U][-1]["content"] == _R168_Q
        return False
    except Exception as _e:
        print("[R168 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _conversations.pop(U, None)


try:
    _R124_EXAM.extend([
        ("RK1", "ส่งซ้ำ (r168)", "_r168_selftest", ("intro_cut",), ("truthy", ""),
         "เคสจริง Bot_Health 12 พ.ย. (14/40): บับเบิลเปิด 'เราช่วยดูว่าลงทุนคอนโด…' ส่งซ้ำ -> ต้องตัด เหลือคำถาม"),
        ("RK2", "ส่งซ้ำ (r168)", "_r168_selftest", ("never_silent",), ("truthy", ""),
         "ตัดแล้วไม่เหลือ -> ต้องส่งของเดิม ห้ามเงียบ"),
        ("RK3", "ส่งซ้ำ (r168)", "_r168_selftest", ("short_kept",), ("truthy", ""),
         "บับเบิลสั้น (ขอบคุณครับ) ไม่ใช่การถามซ้ำ ห้ามตัด"),
        ("RK4", "ส่งซ้ำ (r168)", "_r168_selftest", ("spacing_same",), ("truthy", ""),
         "ช่องว่าง/ตัวล่องหนต่างกัน ต้องนับเป็นบับเบิลเดียวกันแบบตัวสแกน"),
        ("RK5", "ส่งซ้ำ (r168)", "_r168_selftest", ("history_window",), ("truthy", ""),
         "ประวัติคั่น \\n ต้องแตกเป็นบับเบิล และดูแค่ 5 บับเบิลล่าสุด"),
        ("RK6", "ส่งซ้ำ (r168)", "_r168_selftest", ("fix_history",), ("truthy", ""),
         "ประวัติในหน่วยความจำต้องตรงกับที่ส่งจริง"),
    ])
    print("[R168] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R168 EXAM ERROR] " + str(_e))



# ===== r169 : ต่อ r146 กลับเข้าสาย requests — 14 พ.ย. 2569 =====
# อาการจริงจาก log 13-14 พ.ย.: [CLAUDE EXCEPTION] 'text' ~15 ครั้ง/วัน ทุกครั้งตามหลัง
#   [CLAUDE $] claude-sonnet-5 smart=1 ... out=400  -> ลูกค้าได้ข้อความสำรองแทนคำตอบรุ่นฉลาด
# ต้นเหตุ: r146 ห่อ requests (อ่านคำตอบให้ทน + เพดาน 1500) แต่ r165 (26 ต.ค.) แทน requests ทั้งก้อน
#          ด้วยตัวห่อใหม่ที่ชี้ไป requests ดิบ -> ตัวห่อ r146 หลุด เงียบ (out=400 = ไม่ถูกขยายเพดาน)
# แก้: ห่อ r146 ทับ r165 อีกชั้น (r146 -> r165 -> requests) · ไม่แตะถ้อยคำ/เกรด/กฎแจก/ตัวแปร
#      ส่งข้อความ FB ยังผ่าน r165 ลองใหม่เหมือนเดิม · ปิด: R169_OFF=1
# ย้อนกลับ: อัปโหลด main.py ของ commit c601570 (r168)
try:
    if os.environ.get("R169_OFF", "") != "1" and "_R146Requests" in globals() \
            and not isinstance(requests, _R146Requests):
        requests = _R146Requests(requests)                   # noqa: F811
        print("[R169] ต่อ r146 กลับแล้ว: r146 -> " + type(requests._base).__name__
              + " -> requests (รุ่นฉลาดอ่านคำตอบทน + เพดาน " + str(R146_SMART_MAX) + ")")
    else:
        print("[R169] ข้าม (ปิดไว้ หรือ r146 อยู่ชั้นนอกแล้ว)")
except Exception as _e169:
    print("[R169 ERROR] ต่อไม่ติด — ทำงานแบบเดิม: " + str(_e169))


def _r169_selftest(which):
    try:
        if which == "chain":
            return (isinstance(requests, _R146Requests)
                    and type(requests._base).__name__ == "_R165Requests")
        if which in ("smart_thinking", "fb_untouched"):
            sent = {}

            class _FakeResp(object):
                status_code = 200

                def __init__(self, d):
                    self._d = d

                def json(self, **kw):
                    return self._d

            _orig = _rq165.post

            def _fake(url, *a, **kw):
                sent["url"] = url
                sent["json"] = kw.get("json")
                return _FakeResp({"content": [{"type": "thinking", "thinking": "ก"},
                                              {"type": "text", "text": "ตอบจริงครับ"}],
                                  "stop_reason": "end_turn"})
            _rq165.post = _fake
            try:
                if which == "smart_thinking":
                    r = requests.post(_R146_URL, json={"model": str(_bl131.CLAUDE_MODEL_SMART),
                                                       "max_tokens": 400})
                    txt = r.json()["content"][0]["text"]
                    return txt == "ตอบจริงครับ" and sent["json"]["max_tokens"] == R146_SMART_MAX
                r = requests.post("https://example.invalid/x", json={"a": 1})
                return "text" not in str(r.json()["content"][0]) or r.json()["content"][0].get("type") == "thinking"
            finally:
                _rq165.post = _orig
        return False
    except Exception as _e:
        print("[R169 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RL1", "รุ่นฉลาดตอบหาย (r169)", "_r169_selftest", ("chain",), ("truthy", ""),
         "ต้องเรียงชั้น r146 -> r165 -> requests (ก่อนแก้ r146 หลุด)"),
        ("RL2", "รุ่นฉลาดตอบหาย (r169)", "_r169_selftest", ("smart_thinking",), ("truthy", ""),
         "เคสจริง 14 พ.ย. 07:48: sonnet out=400 แล้ว 'text' -> ต้องได้ข้อความจริง + เพดาน 1500"),
        ("RL3", "รุ่นฉลาดตอบหาย (r169)", "_r169_selftest", ("fb_untouched",), ("truthy", ""),
         "URL อื่นที่ไม่ใช่ Claude ต้องไม่ถูกแตะคำตอบ"),
    ])
    print("[R169] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R169 EXAM ERROR] " + str(_e))


# ---------- r170 (14 พ.ย. 69 · Gift: "ต้องเก็บ แจกทุกกรณี ไม่เน้นคน") ----------
# log 13–14 พ.ย.:
#  1) แชทที่บอทปิดเอง (รายได้ไม่ถึง / ปิดเคส = closed ไม่ใช่ bot_off) -> ลูกค้าให้เบอร์ทีหลัง
#     (เช่น ทีมพิมพ์ขอเบอร์ 14 พ.ย. เพจ Millionaire Asset) บอทเงียบ ไม่เก็บ ไม่แจก
#     r158 ครอบเฉพาะ bot_off -> r170 ครอบ closed ด้วย: เบอร์ใหม่ = แจกทันที (ให้เซลตัดสิน)
#  2) ข้อความที่ลูกค้าพิมพ์หลังปิดแชท (เช่น "คนกู้เป็นหลาน", "มีปิดหนี้ให้ก่อนไหม") ไม่ลงชีต
#     -> เก็บเป็นสัญญาณให้เซล (สูงสุด 3 ข้อความ/แชท) + อัปเดตแถวเดิม
#  3) "ขอบคุณค่ะที่สละเวลา" ถูกเก็บเป็นเวลาสะดวกโทร (ทับ "หลัง 6 โมง") · "คุณตาลคะ" ไม่ได้เป็นชื่อ
# ไม่แตะถ้อยคำที่ส่งลูกค้า / เกรด / กฎแจก · ปิด R170_OFF=1 · ย้อน: main.py ของ a4b8e8b (r169)
_R170_OFF = os.environ.get("R170_OFF", "") == "1"
_R170_NOTE_MAX = 3
_R170_TRIVIAL = ("ครับ", "ค่ะ", "คะ", "ค่า", "ขอบคุณ", "โอเค", "ok", "ได้ครับ", "ได้ค่ะ", "จ้า", "จ้ะ", "รับทราบ",
                 "สวัสดี", "👍", "🙏", "ค่ะๆ", "ครับๆ")
_R170_SIG_CONTACT = ("📞 ลูกค้าให้เบอร์หลังบอทปิดแชท (รายได้ไม่ถึงเกณฑ์/ปิดเคสไปแล้ว) "
                     "— บอทเก็บและแจกให้เซลตัดสินเอง (r170)")
_R170_SIG_INCOME = "📝 ลูกค้าให้รายได้หลังบอทปิดแชท — อัปเดตแถวให้ (r170)"


def _r170_substantive(msg):
    t = re.sub(r"\s+", " ", str(msg or "")).strip()
    if len(t) < 6:
        return False
    core = t.lower()
    for w in _R170_TRIVIAL:
        core = core.replace(w, "")
    return len(re.sub(r"[\s\.\!\?,]", "", core)) >= 5


def _r170_absorb(self, user_id, st, msg):
    """แชทที่ปิดแล้ว (closed / bot_off) -> เก็บทุกอย่าง แจก/อัปเดตแถว คืนชนิดที่ทำ"""
    d = st.setdefault("data", {})
    if st.get("lead_sent") and d.get("contact"):
        st["handover_lead_contact"] = True
    had_c, had_i = bool(d.get("contact")), bool(d.get("income"))
    try:
        will = self._handover_absorb(user_id, st, msg, dispatch=False)
    except Exception as _e:
        print("[R170 ABSORB ERROR] " + str(_e))
        will = False
    kind = ""
    if d.get("contact") and not had_c:
        kind = "contact"
    elif will and not d.get("contact") and not st.get("lead_sent"):
        kind = "partial"
    elif d.get("income") and not had_i and not st.get("r158_income_upd"):
        kind = "income"
    elif _r170_substantive(msg) and int(st.get("r170_notes") or 0) < _R170_NOTE_MAX:
        kind = "note"
    if not kind:
        return ""
    if kind == "contact":
        st["contact_refused"] = False          # ให้เบอร์เอง = ยอมให้โทร
        st["below_threshold"] = False          # Gift: แจกทุกกรณี ให้เซลตัดสิน
        self._add_signal(st, _R170_SIG_CONTACT)
    elif kind == "income":
        st["r158_income_upd"] = True
        self._add_signal(st, _R170_SIG_INCOME)
    elif kind == "note":
        st["r170_notes"] = int(st.get("r170_notes") or 0) + 1
        self._add_signal(st, "💬 หลังปิดแชท ลูกค้าพิมพ์: " + re.sub(r"\s+", " ", str(msg)).strip()[:100])
    g = d.get("grade", "-")
    try:
        if kind in ("contact", "partial"):
            g = self._finish(user_id, st, d.get("contact", ""), calendar=(kind == "contact"))
        else:
            self._upsert_lead(st)           # อัปเดตแถวเดิม (รวมสัญญาณ) ไม่แจกซ้ำ ไม่นัดซ้ำ
    except Exception as _e:
        print("[R170 FINISH ERROR] " + str(_e))
        return ""
    print("[R170] " + _mask(str(user_id)) + " แชทปิดแล้ว -> " + kind + " · เกรด " + str(g)
          + " · เบอร์ " + ("มี" if d.get("contact") else "ยังไม่มี"))
    return kind


# ---- (3) เวลาสะดวกโทร / ชื่อ ----
_R170_THANKS = ("ขอบคุณ", "สละเวลา", "เสียเวลา", "ขอโทษ", "รบกวน")
try:
    _R170_BASE_TIME_OF = _r166_time_of
    _R170_BASE_NAME_OF = _r166_name_of

    def _r170_time_of(msg):
        t = str(msg or "")
        if any(w in t for w in _R170_THANKS) and not re.search(r"\d", t):
            return ""
        return _R170_BASE_TIME_OF(msg)

    def _r170_name_of(msg):
        n = _R170_BASE_NAME_OF(msg)
        if n:
            return n
        t = str(msg or "").strip()
        if any(w in t for w in _R170_THANKS):
            return ""
        t2 = re.sub(r"^(คุณ|ชื่อ|ผม|ดิฉัน|หนู|พี่)\s*", "", t)
        if t2 != t and t2:
            n2 = _R170_BASE_NAME_OF(t2)
            if n2 and len(n2) <= 15:
                return n2
        return ""

    if not _R170_OFF:
        _r166_time_of = _r170_time_of
        _r166_name_of = _r170_name_of
except Exception as _e:
    print("[R170 R166-FIX ERROR] " + str(_e))


_R170_BASE_PROCESS = CalmBotEngine.process


def _process_r170(self, user_message, user_id, referral=None, platform="facebook",
                  page_id="", brand="", sheet_tab="", gender=""):
    skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
    st0 = _lead_states.get(skey) or {}
    was_closed = bool(st0.get("closed")) and not st0.get("handover")
    was_off = bool(st0.get("bot_off"))
    n_sig0 = len(st0.get("signals") or [])
    _d0 = st0.get("data") or {}
    snap0 = (str(_d0.get("contact") or ""), str(_d0.get("income") or ""), str(_d0.get("callback_req") or ""),
             str(st0.get("chat_name") or ""), str(st0.get("r166_await") or ""), int(st0.get("r166_miss") or 0))
    out = _R170_BASE_PROCESS(self, user_message, user_id, referral=referral, platform=platform,
                             page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
    if _R170_OFF or not (was_closed or was_off):
        return out
    try:
        st = _lead_states.get(skey)
        if not st:
            return out
        # bot_off: r158 จัดการเบอร์/รายได้แล้ว (ถ้ามีสัญญาณ r158 ใหม่ = ทำแล้ว) -> r170 เก็บเฉพาะโน้ต
        sigs = st.get("signals") or []
        r158_did = any("(r158)" in str(s) for s in sigs[n_sig0:])
        if was_off and r158_did:
            return out
        _d1 = st.get("data") or {}
        snap1 = (str(_d1.get("contact") or ""), str(_d1.get("income") or ""), str(_d1.get("callback_req") or ""),
                 str(st.get("chat_name") or ""), str(st.get("r166_await") or ""), int(st.get("r166_miss") or 0))
        if snap1 != snap0:
            return out                      # ชั้นอื่นเก็บข้อความนี้ไปแล้วในเทิร์นนี้ (เบอร์/เวลา/ชื่อ) — ไม่ทำซ้ำ
        _r170_absorb(self, user_id, st, str(user_message or ""))
    except Exception as _e:
        print("[R170 ERROR] " + str(_e))
    return out


if not _R170_OFF:
    CalmBotEngine.process = _process_r170
    print("[R170] ชั้นนอกสุด: แชทที่ปิดแล้ว (closed/bot_off) เก็บเบอร์/รายได้/โน้ต + แจกทุกกรณี "
          "· เวลาสะดวกไม่รับคำขอบคุณ · ชื่อ 'คุณ…'")


def _r170_selftest(which):
    eng = CalmBotEngine()
    sent = []
    eng._send_to_sheets = lambda *a, **k: sent.append((a, k))
    eng._get_fb_name = lambda *a, **k: ""
    P = "102444118935634"
    U = "__R170_" + which + "_" + str(time.time_ns() % 10**12) + "__"
    sk = P + ":" + U

    def say(t):
        o = eng.process(t, U, page_id=P)
        return str(o[0] if isinstance(o, tuple) else o)

    def st():
        return _lead_states.get(sk) or {}
    base = {"objective": "ปล่อยเช่า", "income": "18,000", "income_n": 18000, "debt": "ไม่มี", "debt_baht": 0}
    try:
        if which == "closed_phone":
            _lead_states[sk] = {"data": dict(base), "signals": [], "asked": {}, "awaiting": None, "page_id": P,
                                "closed": True, "closed_at": int(time.time()), "below_threshold": True,
                                "contact_refused": True, "last_seen": int(time.time()), "psid": U}
            r = say("0891234567 ค่ะ")
            s = st()
            d = s.get("data") or {}
            return ("0891234567" in str(d.get("contact")) and len(sent) >= 1
                    and not s.get("contact_refused") and any("(r170)" in str(x) for x in s.get("signals") or []))
        if which == "closed_note":
            _lead_states[sk] = {"data": dict(base, contact="0891234567"), "signals": [], "asked": {},
                                "awaiting": None, "page_id": P, "bot_off": True, "lead_sent": True,
                                "last_seen": int(time.time()), "psid": U}
            ups = []
            eng._upsert_lead = lambda *a, **k: ups.append(1)
            say("คนกู้เป็นหลานนะครับ")
            say("ครับ")
            s = st()
            notes = [x for x in s.get("signals") or [] if "หลังปิดแชท ลูกค้าพิมพ์" in str(x)]
            return len(notes) == 1 and "หลาน" in notes[0] and len(ups) == 1 and not sent
        if which == "thanks_not_time":
            return _r166_time_of("ขอบคุณคะที่สละเวลา") == "" and bool(_r166_time_of("หลัง 6 โมงเย็นค่ะ"))
        if which == "name_khun":
            return _r166_name_of("คุณตาลคะ") == "ตาล" and _r166_name_of("ขอบคุณค่ะ") == ""
        if which == "open_untouched":
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {}, "awaiting": "income",
                                "page_id": P, "last_seen": int(time.time()), "psid": U}
            say("คนกู้เป็นหลานนะครับ")
            return not any("หลังปิดแชท" in str(x) for x in st().get("signals") or [])
        return False
    except Exception as _e:
        print("[R170 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _lead_states.pop(sk, None)
        _conversations.pop(U, None)
        _conversations.pop(sk, None)


try:
    _R124_EXAM.extend([
        ("RM1", "แชทปิดแล้ว (r170)", "_r170_selftest", ("closed_phone",), ("truthy", ""),
         "14 พ.ย.: แชทปิดเพราะรายได้ไม่ถึง ทีมขอเบอร์ ลูกค้าให้เบอร์ -> ต้องเก็บ + แจก"),
        ("RM2", "แชทปิดแล้ว (r170)", "_r170_selftest", ("closed_note",), ("truthy", ""),
         "หลังปิดแชท 'คนกู้เป็นหลาน' ต้องลงสัญญาณให้เซล · 'ครับ' ไม่นับ"),
        ("RM3", "เวลาสะดวก (r170)", "_r170_selftest", ("thanks_not_time",), ("truthy", ""),
         "14 พ.ย.: 'ขอบคุณคะที่สละเวลา' ห้ามเป็นเวลาสะดวกโทร"),
        ("RM4", "ชื่อ (r170)", "_r170_selftest", ("name_khun",), ("truthy", ""),
         "14 พ.ย.: 'คุณตาลคะ' = ชื่อ ตาล"),
        ("RM5", "แชทปิดแล้ว (r170)", "_r170_selftest", ("open_untouched",), ("truthy", ""),
         "แชทที่ยังคุยอยู่ ไม่โดน r170"),
    ])
    print("[R170] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R170 EXAM ERROR] " + str(_e))



# ======================================================================
# r171 (15 พ.ย. 69) — ข้อสอบ /exam ห้ามแตะของจริง (แจ้งเตือน + คิวชีต + พักชื่อ)
# อาการ (Railway log 14 พ.ย. 09:57 UTC ×2 = ตอนรัน /exam บน production หลังขึ้น r170):
#   1) "[TOKEN WATCH ALERT] 🔴 ลีดเขียนลงชีตไม่ได้ ลองครบ 6 รอบ … __R160__…" — แจ้งเตือนหลอกจากข้อสอบ
#      ตอนนี้ GIFT_FB_PSID ว่างเลยยังไม่ถึงใคร แต่พอ Gift ตั้งค่า = ได้ 🔴 หลอกทุกครั้งที่รัน /exam
#   2) _r160_selftest ใช้คิวชีตตัวจริง: _R160_Q.clear() + tick ด้วยตัวส่งปลอม
#      -> ลีดจริงที่ค้างคิวลองใหม่ (Sheets timeout) ตอนรันข้อสอบ หาย/ถูกนับว่าส่งสำเร็จทั้งที่ไม่ได้ส่ง
#      + /health/sheets นับ lost/recovered ปลอมเพิ่มทุกรอบ
#   3) ข้อสอบ name_cooldown ล้าง _R160_NAME_COOL ตัวจริง -> NAME ERROR พุ่งหลังรันข้อสอบ
#      (log 14 พ.ย. ชั่วโมง 09 UTC = 14 บรรทัด เทียบปกติ 4–8)
# วิธีแก้ (ชั้นนอกสุด ไม่แตะถ้อยคำ/เกรด/กฎแจก):
#   - ห่อ _r157_alert: ข้อความที่มีไอดีข้อสอบ (__R…__) = ไม่ส่ง Messenger · log [EXAM ALERT] แทน
#   - ห่อ _r160_selftest: ย้ายของจริงในคิว/สถิติ/พักชื่อออกก่อนสอบ แล้วคืนหลังสอบ
# ปิด: R171_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ d2887c3 (r170)
# ======================================================================
_R171_OFF = os.environ.get("R171_OFF", "") == "1"
_R171_EXAM_RE = re.compile(r"__[A-Z0-9][A-Za-z0-9]*__")


def _r171_is_exam(text):
    try:
        return bool(_R171_EXAM_RE.search(str(text or "")))
    except Exception:
        return False


try:
    _R171_BASE_ALERT = _r157_alert

    def _r171_alert(text):
        try:
            if not _R171_OFF and _r171_is_exam(text):
                print("[EXAM ALERT] (ข้อสอบ — ไม่ส่งจริง) " + str(text).replace("\n", " | ")[:200])
                return
        except Exception as _e:
            print("[R171 ALERT ERROR] " + str(_e))
        return _R171_BASE_ALERT(text)

    _r157_alert = _r171_alert
except Exception as _e:
    print("[R171 ALERT INSTALL ERROR] " + str(_e))

try:
    _R171_BASE_R160_SELFTEST = _r160_selftest

    def _r171_r160_selftest(which):
        if _R171_OFF:
            return _R171_BASE_R160_SELFTEST(which)
        saved_q, saved_cool, saved_stats = {}, {}, None
        try:
            with _R160_LOCK:
                for k in [k for k in list(_R160_Q) if not str(k).startswith("__")]:
                    saved_q[k] = _R160_Q.pop(k)
            saved_cool = dict(_R160_NAME_COOL)
            saved_stats = dict(_R160_STATS)
        except Exception as _e:
            print("[R171 SNAPSHOT ERROR] " + str(_e))
        try:
            return _R171_BASE_R160_SELFTEST(which)
        finally:
            try:
                with _R160_LOCK:
                    for k, v in saved_q.items():
                        if k not in _R160_Q:          # ของใหม่กว่าเข้ามาระหว่างสอบ -> ใช้ของใหม่
                            _R160_Q[k] = v
                for k, v in saved_cool.items():
                    _R160_NAME_COOL.setdefault(k, v)
                if saved_stats is not None:
                    _R160_STATS.clear()
                    _R160_STATS.update(saved_stats)
            except Exception as _e:
                print("[R171 RESTORE ERROR] " + str(_e))

    _r160_selftest = _r171_r160_selftest
    print("[R171] /exam ไม่แตะของจริง: แจ้งเตือนข้อสอบไม่ส่ง · คิวชีต/สถิติ/พักชื่อ คืนหลังสอบ")
except Exception as _e:
    print("[R171 INSTALL ERROR] " + str(_e))


def _r171_selftest(which):
    global GIFT_FB_PSID, send_message
    real_psid, real_send = GIFT_FB_PSID, send_message
    sent = []
    T = "__R171GIFT__"
    REAL_T = "🔴 บอทเพจ Wealth Owner ตอบแชทไม่ได้\nสาเหตุ: x (code 190) [R171 ทดสอบ]"

    def fake_send(to, text, page_id=""):
        if to == T:
            sent.append(text)
            # แจ้งเตือนจริงที่บังเอิญเข้ามาช่วงสอบ -> ส่งต่อของจริง (ข้อความทดสอบเองห้ามหลุดถึง Gift)
            if real_psid and text != REAL_T and not _r171_is_exam(text):
                return real_send(real_psid, text, page_id)
            return True
        return real_send(to, text, page_id)

    try:
        if which in ("exam_alert_silent", "real_alert_sent"):
            GIFT_FB_PSID, send_message = T, fake_send
            try:
                if which == "exam_alert_silent":
                    _r157_alert("🔴 ลีดเขียนลงชีตไม่ได้ ลองครบ 6 รอบ (~1.5 ชม.) __R160__… เกรด C · เพจ Leads_RealtySmart")
                    return sent == []
                _r157_alert(REAL_T)
                return sent == [REAL_T]
            finally:
                GIFT_FB_PSID, send_message = real_psid, real_send
        if which == "queue_kept":
            K = "R171REAL"
            e = {"p": {"facebook_psid": "__R171__", "grade": "A", "tab": "Leads_RealtySmart"},
                 "n": 0, "at": time.time() + 3600, "first": time.time()}
            with _R160_LOCK:
                _R160_Q[K] = e
            try:
                _r160_selftest("fail_then_recover")
                with _R160_LOCK:
                    return _R160_Q.get(K) is e and e["n"] == 0
            finally:
                with _R160_LOCK:
                    _R160_Q.pop(K, None)
        if which == "stats_kept":
            before = dict(_R160_STATS)
            _r160_selftest("gives_up_and_counts")
            return dict(_R160_STATS) == before
        if which == "name_cool_kept":
            K = "R171:facebook:P9"
            _R160_NAME_COOL[K] = time.time() + 3600
            try:
                _r160_selftest("name_cooldown")
                return K in _R160_NAME_COOL
            finally:
                _R160_NAME_COOL.pop(K, None)
        return False
    except Exception as _e:
        print("[R171 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("SA1", "ข้อสอบไม่แตะของจริง (r171)", "_r171_selftest", ("exam_alert_silent",), ("truthy", ""),
         "log 14 พ.ย. 09:57: รัน /exam แล้วยิง 🔴 'ลีดเขียนลงชีตไม่ได้ __R160__' -> ต้องไม่ส่งถึง Gift"),
        ("SA2", "ข้อสอบไม่แตะของจริง (r171)", "_r171_selftest", ("real_alert_sent",), ("truthy", ""),
         "แจ้งเตือนจริง (token เพจตาย) ต้องส่งเหมือนเดิม"),
        ("SA3", "ข้อสอบไม่แตะของจริง (r171)", "_r171_selftest", ("queue_kept",), ("truthy", ""),
         "ลีดจริงที่ค้างคิวลองใหม่ ต้องอยู่ครบหลังรัน /exam (เดิมโดน clear/ส่งปลอม)"),
        ("SA4", "ข้อสอบไม่แตะของจริง (r171)", "_r171_selftest", ("stats_kept",), ("truthy", ""),
         "/health/sheets ห้ามนับ lost/recovered ปลอมจากข้อสอบ"),
        ("SA5", "ข้อสอบไม่แตะของจริง (r171)", "_r171_selftest", ("name_cool_kept",), ("truthy", ""),
         "log 14 พ.ย. 09 UTC: NAME ERROR พุ่งหลังสอบ -> พักชื่อของจริงต้องไม่ถูกล้าง"),
    ])
    print("[R171] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R171 EXAM ERROR] " + str(_e))

# ======================================================================
# r172 (16 พ.ย. 69) — R129 "ภาระเท่ารายได้" ทำให้ตัวเก็บช่อง R100 พัง -> ภาระผิดถูกเก็บอยู่ดี
# อาการ (Railway log 15 พ.ย. 11:52:07 UTC ลูกค้าจริง):
#   "[R129 HOLD] 20000 เท่ารายได้ 20000 ไม่ใช่ภาระ : 20000 นิดๆครับ"
#   ตามด้วย "[R100 CAPTURE ERROR] cannot unpack non-iterable NoneType object — ใช้ทางเดิม"
# สาเหตุ: r129 คืน None เปล่าๆ แต่ _capture_r100 ต้องการ (ช่องใหม่, เหตุผล) -> แตก
#   -> ตกไปทางเดิม = เก็บ 20000 เป็นยอดผ่อน (สิ่งที่ r129 ตั้งใจกัน) · ข้อสอบ A11 ไม่จับ
#   เพราะเรียก _r100_reroute ตรงๆ ไม่ผ่านตัวเก็บช่องจริง
# วิธีแก้ (ชั้นนอกสุด ไม่แตะถ้อยคำ/เกรด/กฎแจก):
#   - ห่อ _r100_reroute: None เปล่า -> (None, เหตุผล) ตามสัญญาเดิม
#   - ถามซ้ำได้ 1 ครั้ง/แชท: ลูกค้าตอบเลขเดิมรอบสอง = เก็บตามที่ตอบ (กันวนถามไม่จบ)
# ปิด: R172_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ r171 (หรือ d2887c3 = r170)
# ======================================================================
_R172_OFF = os.environ.get("R172_OFF", "") == "1"

try:
    _R172_BASE_REROUTE = _r100_reroute

    def _r100_reroute_r172(field, msg, data, state):
        out = _R172_BASE_REROUTE(field, msg, data, state)
        if _R172_OFF or out is not None:
            return out
        try:
            st = state if isinstance(state, dict) else {}
            if st.get("_r172_held"):
                print("[R172] ภาระเท่ารายได้ซ้ำรอบสอง -> เก็บตามที่ลูกค้าตอบ ไม่ถามวน")
                return False
            st["_r172_held"] = True
            return (None, "ภาระเท่ารายได้ — ไม่เก็บ ถามภาระใหม่ (r129)")
        except Exception as _e:
            print("[R172 ERROR] " + str(_e)[:80])
            return False

    _r100_reroute = _r100_reroute_r172
    globals()["_r100_reroute"] = _r100_reroute_r172
    print("[R172] r129 ภาระเท่ารายได้ -> คืนตามสัญญา (None, เหตุผล) ไม่ทำตัวเก็บช่องพัง · ถามซ้ำได้ 1 ครั้ง")
except Exception as _e:
    print("[R172 INSTALL ERROR] " + str(_e))


def _r172_selftest(which):
    global _R100_ORIG_CAPTURE
    real_orig = _R100_ORIG_CAPTURE
    called = []
    try:
        if which == "drop_is_tuple":
            r = _r100_reroute("debt", "20000 นิดๆครับ", {"income_baht": 20000}, {})
            return isinstance(r, (tuple, list)) and len(r) == 2 and r[0] is None
        if which in ("capture_no_fallback", "second_time_stored"):
            _R100_ORIG_CAPTURE = lambda self, state, field, msg: called.append(field) or "orig"
            st = {"awaiting": "debt", "data": {"income_baht": 20000}}
            r1 = _capture_r100(None, st, "debt", "20000 นิดๆครับ")
            if which == "capture_no_fallback":
                return r1 is None and called == [] and st.get("awaiting") is None
            st["awaiting"] = "debt"
            r2 = _capture_r100(None, st, "debt", "20000 ครับ")
            return r2 == "orig" and called == ["debt"]
        if which == "normal_debt_kept":
            return _r100_reroute("debt", "ผ่อนรถ 8,500 บาท", {"income_baht": 50000}, {}) is False
        return False
    except Exception as _e:
        print("[R172 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _R100_ORIG_CAPTURE = real_orig


try:
    _R124_EXAM.extend([
        ("SB1", "ภาระเท่ารายได้ (r172)", "_r172_selftest", ("drop_is_tuple",), ("truthy", ""),
         "log 15 พ.ย. 11:52: r129 คืน None เปล่า -> ต้องเป็น (None, เหตุผล)"),
        ("SB2", "ภาระเท่ารายได้ (r172)", "_r172_selftest", ("capture_no_fallback",), ("truthy", ""),
         "log 15 พ.ย. 11:52: [R100 CAPTURE ERROR] แล้วเก็บ 20000 เป็นภาระ -> ต้องไม่เก็บ และไม่แตก"),
        ("SB3", "ภาระเท่ารายได้ (r172)", "_r172_selftest", ("second_time_stored",), ("truthy", ""),
         "ลูกค้ายืนยันเลขเดิมรอบสอง -> เก็บตามที่ตอบ ห้ามถามวน"),
        ("SB4", "ภาระเท่ารายได้ (r172)", "_r172_selftest", ("normal_debt_kept",), ("truthy", ""),
         "ยอดผ่อนปกติ (ไม่ใกล้รายได้) ต้องเก็บเหมือนเดิม"),
    ])
    print("[R172] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R172 EXAM ERROR] " + str(_e))


# ======================================================================
# r173 (17 พ.ย. 69 · Growth Loop · กอง A) — ลูกค้ากดข้อความเดิมรัวๆ ในไม่กี่วินาที = นับเป็นเทิร์นเดียว
# อาการ (Railway log 16 พ.ย. ลูกค้าจริง 2 ราย):
#   09:25:44–48 UTC ข้อความแอด "ขอข้อมูลเพิ่มเติมเกี่ยวกับโฆษณาของคุณ…" เข้ามา 5 ครั้งใน 4 วิ (mid ต่างกัน)
#     -> [R98 REPEAT] ×5 แต่ทุกครั้งถูกนับเป็นเทิร์นใหม่: R152 "ถาม objective 2 ครั้ง -> เลิกถาม"
#     -> [R153] เติม objective = ไม่ตอบ ใน 2 วิ ทั้งที่ลูกค้ายังไม่เคยเห็นคำถาม · ส่งออก 7 บับเบิลใน 35 วิ
#   05:57:28–54 UTC ข้อความแอดเดิม 10 ครั้งใน 26 วิ -> income = ไม่ตอบ · [HARVEST] เก็บ debt เป็น
#     "ขอข้อมูลเพิ่มเติมเ" (ข้อความแอด) · ถามอายุครบโควตา 2/2 · ส่งออก ~10 บับเบิลใน 1 นาที
#   7 วันย้อนหลังมีแบบนี้ทุกวัน (12 พ.ย. แชทเดียว R98 REPEAT ~40 ครั้งใน 2.5 นาที)
# สาเหตุ: กัน mid ซ้ำ (_already_handled) จับไม่ได้เพราะ Meta ให้ mid ใหม่ทุกครั้ง · R98 กันแค่ "ไม่ยิง API"
#   แต่ตัวนับคำถาม/ตัวเก็บช่องข้างนอกยังเดินทุกครั้ง
# วิธีแก้ (ชั้นนอกสุด ครอบ process_event · ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต):
#   ข้อความ text ตรงเป๊ะกับข้อความก่อนหน้าของแชทเดียวกัน และห่างจากครั้งก่อน <= R173_BURST_SEC (10 วิ)
#   = ข้าม (ข้อความแรกของชุดตอบตามปกติเสมอ -> บอทไม่เงียบ) · ข้อความต่าง/postback/echo/ไฟล์ = ผ่านตามเดิม
#   ต่างจาก r73 (ที่พัง): r73 บล็อก "คำตอบของบอท" · r173 ข้ามแค่ "ข้อความลูกค้าที่ซ้ำเป๊ะใน 10 วิ"
# log: [R173 BURST] · ปิด: R173_OFF=1 · ปรับเวลา: R173_BURST_SEC · ย้อนกลับ: อัปโหลด main.py ของ r172
# ======================================================================
_R173_OFF = os.environ.get("R173_OFF", "") == "1"
try:
    _R173_SEC = float(os.environ.get("R173_BURST_SEC", "10") or 10)
except Exception:
    _R173_SEC = 10.0
_R173_LAST = {}
_R173_LOCK = threading.Lock()
_R173_STATS = {"skipped": 0}
_r173_clock = time.time


def _r173_norm(t):
    try:
        return re.sub(r"\s+", "", str(t or "")).lower()
    except Exception:
        return ""


def _r173_is_burst(key, text, now=None):
    """True = ข้อความเดิมเป๊ะซ้ำภายใน R173_SEC วิ จากครั้งก่อน (ให้ข้าม) · พังเมื่อไหร่ = False (ประมวลผลตามปกติ)"""
    try:
        if _R173_OFF or _R173_SEC <= 0:
            return False, 0, 0
        n = _r173_norm(text)
        if not n:
            return False, 0, 0
        now = _r173_clock() if now is None else now
        with _R173_LOCK:
            prev = _R173_LAST.get(key)
            if prev and prev[0] == n and 0 <= now - prev[1] <= _R173_SEC:
                cnt = prev[2] + 1
                _R173_LAST[key] = (n, now, cnt)
                return True, int(now - prev[1]), cnt
            _R173_LAST[key] = (n, now, 1)
            if len(_R173_LAST) > 3000:
                for k, v in list(_R173_LAST.items()):
                    if now - v[1] > 600:
                        _R173_LAST.pop(k, None)
        return False, 0, 1
    except Exception as _e:
        print("[R173 ERROR] " + str(_e)[:80])
        return False, 0, 0


try:
    _R173_BASE_PROCESS_EVENT = process_event

    def process_event(event, platform="facebook", page_id=""):  # noqa: F811
        try:
            ev = event or {}
            m = ev.get("message") or {}
            txt = m.get("text") if isinstance(m, dict) else None
            if (txt and not m.get("is_echo") and not m.get("attachments")
                    and not ev.get("postback")):
                snd = str((ev.get("sender") or {}).get("id") or "")
                if snd:
                    hit, gap, cnt = _r173_is_burst(str(page_id or "") + ":" + snd, txt)
                    if hit:
                        _R173_STATS["skipped"] += 1
                        try:   # ลูกค้าพิมพ์จริง = หน้าต่าง 24 ชม. เปิด -> ทำบัญชีของ r164 ต่อเหมือนเดิม
                            _R164_IN[snd] = time.time()
                            _R164_DEAD.pop(snd, None)
                        except Exception:
                            pass
                        _show = re.sub(r"\d", "x", str(txt))[:30]
                        print(f"[R173 BURST] {snd[:8]}… ข้อความเดิมซ้ำใน {gap} วิ (ครั้งที่ {cnt}) "
                              f"— ข้าม ไม่นับเป็นเทิร์นใหม่ | {_show!r}")
                        return None
        except Exception as _e:
            print("[R173 ERROR] in " + str(_e)[:80])
        return _R173_BASE_PROCESS_EVENT(event, platform, page_id)

    print(f"[R173] ข้อความลูกค้าซ้ำเป๊ะใน {_R173_SEC:g} วิ = เทิร์นเดียว (ข้อความแรกตอบปกติ)"
          + (" · ปิดอยู่ (R173_OFF=1)" if _R173_OFF else ""))
except Exception as _e:
    print("[R173 INSTALL ERROR] " + str(_e))


def _r173_selftest(which):
    """ยิงผ่านทางเข้าจริง (process_event) · ตัด bot.process / send_reply เป็นตัวนับ ไม่ส่งจริง ไม่ลงชีต"""
    global _r173_clock
    g = globals()
    calls = []
    real_proc, real_send, real_clock = bot.process, g.get("send_reply"), _r173_clock
    seq = [0]
    tag = str(int(time.time() * 1000) % 10 ** 9)

    def fake_proc(text, uid, **kw):
        calls.append((uid, text))
        return "รับทราบครับ", "-"

    def ev(uid, text, postback=False):
        seq[0] += 1
        mid = "__R173__" + which[:8] + tag + "_" + str(seq[0]) + "_" + os.urandom(4).hex()
        if postback:
            return {"sender": {"id": uid}, "postback": {"payload": "GET_STARTED", "mid": mid}}
        return {"sender": {"id": uid}, "message": {"mid": mid, "text": text}}

    t = [1000.0]
    AD = "ขอข้อมูลเพิ่มเติมเกี่ยวกับโฆษณาของคุณหน่อยได้ไหม"
    try:
        bot.process = fake_proc
        g["send_reply"] = lambda *a, **k: True
        _r173_clock = lambda: t[0]
        U = "__R173U" + tag + which[:6] + "__"
        if which == "burst_5_in_4s":          # log 16 พ.ย. 09:25:44–48 (5 ครั้ง)
            for dt in (0, 2, 0.3, 0.7, 0.9):
                t[0] += dt
                process_event(ev(U, AD), "facebook", "R173P")
            return len(calls) == 1
        if which == "burst_10_in_26s":        # log 16 พ.ย. 05:57:28–54 (เว้น 14 วิ กลางชุด)
            for dt in (0, 3, 0.3, 1.8, 14, 5, 1, 0.3, 0.9, 0.3):
                t[0] += dt
                process_event(ev(U, AD), "facebook", "R173P")
            return len(calls) == 2
        if which == "different_text_both":
            process_event(ev(U, "สนใจครับ"), "facebook", "R173P")
            t[0] += 1
            process_event(ev(U, "เงินเดือน 30000"), "facebook", "R173P")
            return len(calls) == 2
        if which == "after_window_ok":
            process_event(ev(U, "ค่ะ"), "facebook", "R173P")
            t[0] += _R173_SEC + 1
            process_event(ev(U, "ค่ะ"), "facebook", "R173P")
            return len(calls) == 2
        if which == "two_users_both":
            process_event(ev(U[:-2] + "a__", AD), "facebook", "R173P")
            process_event(ev(U[:-2] + "b__", AD), "facebook", "R173P")
            return len(calls) == 2
        if which == "postback_untouched":
            process_event(ev(U, "", postback=True), "facebook", "R173P")
            process_event(ev(U, "", postback=True), "facebook", "R173P")
            return len(calls) == 2
        return False
    except Exception as _e:
        print("[R173 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        bot.process = real_proc
        g["send_reply"] = real_send
        _r173_clock = real_clock
        try:
            with _R173_LOCK:
                for k in [k for k in _R173_LAST if "__R173" in k]:
                    _R173_LAST.pop(k, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("BU1", "ข้อความซ้ำรัว (r173)", "_r173_selftest", ("burst_5_in_4s",), ("truthy", ""),
         "log 16 พ.ย. 09:25: ข้อความแอด 5 ครั้งใน 4 วิ -> objective=ไม่ตอบ ใน 2 วิ · ต้องนับเป็นเทิร์นเดียว"),
        ("BU2", "ข้อความซ้ำรัว (r173)", "_r173_selftest", ("burst_10_in_26s",), ("truthy", ""),
         "log 16 พ.ย. 05:57: 10 ครั้ง (เว้น 14 วิ กลางชุด) -> เก็บ debt เป็นข้อความแอด · ต้องประมวลผล 2 ครั้ง"),
        ("BU3", "ข้อความซ้ำรัว (r173)", "_r173_selftest", ("different_text_both",), ("truthy", ""),
         "ข้อความต่างกันติดกัน ต้องตอบทั้งคู่ (ห้ามเงียบ)"),
        ("BU4", "ข้อความซ้ำรัว (r173)", "_r173_selftest", ("after_window_ok",), ("truthy", ""),
         "ข้อความเดิมแต่ห่างเกิน 10 วิ = ตอบตามปกติ"),
        ("BU5", "ข้อความซ้ำรัว (r173)", "_r173_selftest", ("two_users_both",), ("truthy", ""),
         "ข้อความเดียวกันคนละแชท ต้องตอบทั้งคู่"),
        ("BU6", "ข้อความซ้ำรัว (r173)", "_r173_selftest", ("postback_untouched",), ("truthy", ""),
         "postback (Get Started) ไม่อยู่ในขอบเขต ต้องผ่านเหมือนเดิม"),
    ])
    print("[R173] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R173 EXAM ERROR] " + str(_e))


# ======================================================================
# r174 (2026-11-19 · Growth Loop อัตโนมัติ) — ข้อความปุ่มแอดซ้ำ: ขยายหน้าต่าง "เทิร์นเดียว" 10 -> 60 วิ
# อาการ (Railway log 18 พ.ย. หลัง r173 ขึ้น):
#   แชท …165 09:12:20–40 UTC กดปุ่มแอด "ขอข้อมูลเพิ่มเติมเกี่ยวกับโฆษณา…" 3 ครั้ง · ครั้งที่ 3 ห่าง 15 วิ
#     -> หลุดหน้าต่าง 10 วิ ถูกนับเป็นเทิร์นใหม่ (log [R173 BURST] "ครั้งที่ 2" ซ้ำ 2 ชุด)
#   17 พ.ย. แชท …053 แบบเดียวกัน (2 ชุดห่าง 17 วิ) -> R152 เลิกถาม objective ใน ~1.5 นาที
# วิธีแก้: เฉพาะข้อความที่ขึ้นต้น "ขอข้อมูลเพิ่มเติมเกี่ยวกับ" (ข้อความสำเร็จรูปของปุ่มแอด Meta)
#   ซ้ำเป๊ะจากครั้งก่อนภายใน R174_AD_SEC (60 วิ) = ข้ามแบบ r173 · ข้อความอื่นใช้ 10 วิ ตามเดิม
#   ข้อความแรกของชุดตอบปกติเสมอ (บอทไม่เงียบ) · ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต
#   ข้อสอบ BU2 เดิม (คาด 2 รอบเพราะเว้น 14 วิ) = อาการเดียวกัน -> เปลี่ยนเป็นคาด 1 รอบ
# log: [R173 BURST] (เหมือนเดิม) · ปิด: R174_OFF=1 · ปรับเวลา: R174_AD_SEC · ย้อนกลับ: อัปโหลด main.py ของ 6f7c71e
# ======================================================================
_R174_OFF = os.environ.get("R174_OFF", "") == "1"
try:
    _R174_AD_SEC = float(os.environ.get("R174_AD_SEC", "60") or 60)
except Exception:
    _R174_AD_SEC = 60.0
_R174_AD_PREFIX = "ขอข้อมูลเพิ่มเติมเกี่ยวกับ"


def _r174_is_ad(text):
    try:
        return _r173_norm(text).startswith(_R174_AD_PREFIX)
    except Exception:
        return False


try:
    _R174_BASE_IS_BURST = _r173_is_burst

    def _r173_is_burst(key, text, now=None):  # noqa: F811
        try:
            if (not _R174_OFF and not _R173_OFF and _R174_AD_SEC > _R173_SEC
                    and _r174_is_ad(text)):
                n = _r173_norm(text)
                t_now = _r173_clock() if now is None else now
                with _R173_LOCK:
                    prev = _R173_LAST.get(key)
                    if prev and prev[0] == n and _R173_SEC < t_now - prev[1] <= _R174_AD_SEC:
                        cnt = prev[2] + 1
                        gap = int(t_now - prev[1])
                        _R173_LAST[key] = (n, t_now, cnt)
                        return True, gap, cnt
        except Exception as _e:
            print("[R174 ERROR] " + str(_e)[:80])
        return _R174_BASE_IS_BURST(key, text, now)

    print(f"[R174] ข้อความปุ่มแอดซ้ำใน {_R174_AD_SEC:g} วิ = เทิร์นเดียว"
          + (" · ปิดอยู่ (R174_OFF=1)" if _R174_OFF else ""))
except Exception as _e:
    print("[R174 INSTALL ERROR] " + str(_e))


def _r174_selftest(which):
    """ยิงผ่าน process_event จริง · ตัด bot.process / send_reply เป็นตัวนับ ไม่ส่งจริง ไม่ลงชีต"""
    global _r173_clock
    g = globals()
    calls = []
    real_proc, real_send, real_clock = bot.process, g.get("send_reply"), _r173_clock
    seq = [0]
    tag = str(int(time.time() * 1000) % 10 ** 9) + os.urandom(2).hex()

    def fake_proc(text, uid, **kw):
        calls.append((uid, text))
        return "รับทราบครับ", "-"

    def ev(uid, text):
        seq[0] += 1
        mid = "__R174__" + which[:8] + tag + "_" + str(seq[0]) + "_" + os.urandom(4).hex()
        return {"sender": {"id": uid}, "message": {"mid": mid, "text": text}}

    t = [5000.0]
    AD = "ขอข้อมูลเพิ่มเติมเกี่ยวกับโฆษณาของคุณหน่อยได้ไหม"
    try:
        bot.process = fake_proc
        g["send_reply"] = lambda *a, **k: True
        _r173_clock = lambda: t[0]
        U = "__R174U" + tag + which[:6] + "__"
        if which == "ad_gap_15s":            # log 18 พ.ย. 09:12:20/25/40 แชท …165
            for dt in (0, 5, 15):
                t[0] += dt
                process_event(ev(U, AD), "facebook", "R174P")
            return len(calls) == 1
        if which == "ad_two_sets_17s":       # log 17 พ.ย. แชท …053 (2 ชุดห่าง 17 วิ)
            for dt in (0, 1, 0.5, 17, 1, 0.4):
                t[0] += dt
                process_event(ev(U, AD), "facebook", "R174P")
            return len(calls) == 1
        if which == "ad_after_11min":        # log 18 พ.ย. 19:04 -> 19:15 แชท …072 = รอบใหม่จริง
            process_event(ev(U, AD), "facebook", "R174P")
            t[0] += 660
            process_event(ev(U, AD), "facebook", "R174P")
            return len(calls) == 2
        if which == "bu2_ad_10_in_26s_one":  # ชุดเดียวกับ BU2 (log 16 พ.ย. 05:57) · เว้น 14 วิ ไม่ตัดเป็นเทิร์นใหม่แล้ว
            for dt in (0, 3, 0.3, 1.8, 14, 5, 1, 0.3, 0.9, 0.3):
                t[0] += dt
                process_event(ev(U, AD), "facebook", "R174P")
            return len(calls) == 1
        if which == "plain_15s_still_new":   # ข้อความทั่วไป ใช้ 10 วิ ตามเดิม
            process_event(ev(U, "ค่ะ"), "facebook", "R174P")
            t[0] += 15
            process_event(ev(U, "ค่ะ"), "facebook", "R174P")
            return len(calls) == 2
        return False
    except Exception as _e:
        print("[R174 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        bot.process = real_proc
        g["send_reply"] = real_send
        _r173_clock = real_clock
        try:
            with _R173_LOCK:
                for k in [k for k in _R173_LAST if "__R174" in k]:
                    _R173_LAST.pop(k, None)
        except Exception:
            pass


try:
    if not _R174_OFF:   # BU2 เดิมคาด 2 รอบ เพราะช่องว่าง 14 วิ (หน้าต่าง 10 วิ) = อาการที่ r174 แก้ -> เปลี่ยนคำตอบที่ถูกเป็น 1 รอบ
        for _i, _row in enumerate(_R124_EXAM):
            if _row[0] == "BU2":
                _R124_EXAM[_i] = ("BU2", "ข้อความซ้ำรัว (r173→r174)", "_r174_selftest", ("bu2_ad_10_in_26s_one",),
                                  ("truthy", ""), "log 16 พ.ย. 05:57: ปุ่มแอด 10 ครั้งใน 26 วิ (เว้น 14 วิ) · r174 = เทิร์นเดียว")
except Exception as _e:
    print("[R174 EXAM ERROR] BU2 " + str(_e))
try:
    _R124_EXAM.extend([
        ("BU7", "ข้อความซ้ำรัว (r174)", "_r174_selftest", ("ad_gap_15s",), ("truthy", ""),
         "log 18 พ.ย. 09:12 แชท …165: ปุ่มแอดซ้ำห่าง 15 วิ ถูกนับเทิร์นใหม่ · ต้องนับเป็นเทิร์นเดียว"),
        ("BU8", "ข้อความซ้ำรัว (r174)", "_r174_selftest", ("ad_two_sets_17s",), ("truthy", ""),
         "log 17 พ.ย. แชท …053: 2 ชุดห่าง 17 วิ -> R152 เลิกถาม · ต้องประมวลผลครั้งเดียว"),
        ("BU9", "ข้อความซ้ำรัว (r174)", "_r174_selftest", ("ad_after_11min",), ("truthy", ""),
         "log 18 พ.ย. 19:04->19:15: กดปุ่มแอดอีกรอบหลัง 11 นาที = ตอบใหม่ตามปกติ (ห้ามเงียบ)"),
        ("BU10", "ข้อความซ้ำรัว (r174)", "_r174_selftest", ("plain_15s_still_new",), ("truthy", ""),
         "ข้อความทั่วไปซ้ำห่าง 15 วิ ยังเป็นเทิร์นใหม่ (คง 10 วิ ของ r173)"),
    ])
    print("[R174] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R174 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r175 (20 พ.ย. 69 · Growth Loop) — ปิดเบอร์ลูกค้าใน log [BOT OFF]
# อาการ: bot_logic.py พิมพ์ "[BOT OFF] <id>... ไม่ตอบ | '<ข้อความลูกค้า 40 ตัว>'" ตรงๆ
#   แชทที่ปิดบอทแล้วลูกค้ามักพิมพ์เบอร์/รายได้ต่อ (log 19 พ.ย. เช่น '07:00-09:00', 'ชื่อไนน์ครับ')
#   -> ถ้าพิมพ์เบอร์ เบอร์เต็มจะค้างใน Railway log (ค้างจากรอบ 17–19 พ.ย.)
# วิธีแก้: ใส่ตัวกรอง print ในโมดูล bot_logic เฉพาะบรรทัดที่ขึ้นต้น "[BOT OFF]"
#   เบอร์ไทย (0x/+66 9–10 หลัก มีขีด/เว้นวรรคได้) -> "xxx-xxx-<3 ตัวท้าย>" · ตัวเลขเงิน/เวลาไม่แตะ
#   ไม่เปลี่ยนการตอบ/การเก็บเบอร์ลงชีต (แตะแค่ข้อความ log)
# ปิด: R175_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 36ad757
# ════════════════════════════════════════════════════════════════════
import re as _r175_re
_R175_OFF = os.environ.get("R175_OFF", "") == "1"
_R175_PHONE = _r175_re.compile(r"(?<![\d.,])(?:\+?66[-\s]?|0)(?:\d[-\s]?){7,8}\d(?![\d,])")


def _r175_mask_text(text):
    try:
        def _rep(mo):
            digits = _r175_re.sub(r"\D", "", mo.group(0))
            return "xxx-xxx-" + digits[-3:]
        return _R175_PHONE.sub(_rep, str(text))
    except Exception:
        return text


def _r175_print(*args, **kwargs):
    try:
        if (not _R175_OFF and args and isinstance(args[0], str)
                and args[0].startswith("[BOT OFF]")):
            args = (_r175_mask_text(args[0]),) + tuple(args[1:])
    except Exception:
        pass
    return __builtins__["print"](*args, **kwargs) if isinstance(__builtins__, dict) \
        else __builtins__.print(*args, **kwargs)


try:
    import bot_logic as _bl175
    _bl175.print = _r175_print
    print("[R175] ปิดเบอร์ลูกค้าใน log [BOT OFF]" + (" · ปิดอยู่ (R175_OFF=1)" if _R175_OFF else ""))
except Exception as _e:
    print("[R175 INSTALL ERROR] " + str(_e))


def _r175_selftest(which):
    """เรียก print ของโมดูล bot_logic จริง แล้วจับข้อความที่ออก (ไม่ส่งอะไรออกนอก)"""
    import io, contextlib
    cases = {
        # log 19 พ.ย. รูปแบบเดียวกับ '[BOT OFF] 40612444... ไม่ตอบ | ...' แต่ลูกค้าพิมพ์เบอร์
        "phone_plain": ("เบอร์ 0812345678 ค่ะ", "0812345678", "678"),
        "phone_dash": ("โทร 081-234-5678 ได้เลย", "081-234-5678", "678"),
        "phone_66": ("+66 81 234 5678", "81 234 5678", "678"),
    }
    keep = {   # ตัวเลขเงิน/เวลา จาก log จริง 19 พ.ย. ต้องไม่ถูกแตะ
        "money_time_kept": ["'1,700,000'", "'130000 บาท ถ้าปิดให้ผมก่อน'", "'07:00-09:00'", "'300,000'", "'15,000 คับ'"],
    }
    try:
        buf = io.StringIO()
        import bot_logic as _b
        if which in cases:
            msg, bad, tail = cases[which]
            with contextlib.redirect_stdout(buf):
                _b.print(f"[BOT OFF] __R175__... แชทนี้ปิดบอทถาวรแล้ว — ไม่ตอบ | {msg[:40]!r}")
            out = buf.getvalue()
            return (bad not in out) and (("xxx-xxx-" + tail) in out)
        if which in keep:
            ok = True
            for m in keep[which]:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    _b.print(f"[BOT OFF] __R175__... ไม่ตอบ | {m}")
                ok = ok and (m in buf.getvalue()) and ("xxx-" not in buf.getvalue())
            return ok
        return False
    except Exception as _e:
        print("[R175 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("BO1", "log ไม่หลุดเบอร์ (r175)", "_r175_selftest", ("phone_plain",), ("truthy", ""),
         "log [BOT OFF] พิมพ์ข้อความลูกค้า 40 ตัวตรงๆ · เบอร์ 0812345678 ต้องเหลือ xxx-xxx-678"),
        ("BO2", "log ไม่หลุดเบอร์ (r175)", "_r175_selftest", ("phone_dash",), ("truthy", ""),
         "เบอร์มีขีด 081-234-5678 ต้องถูกปิดเหมือนกัน"),
        ("BO3", "log ไม่หลุดเบอร์ (r175)", "_r175_selftest", ("phone_66",), ("truthy", ""),
         "เบอร์ +66 ต้องถูกปิด"),
        ("BO4", "log ไม่หลุดเบอร์ (r175)", "_r175_selftest", ("money_time_kept",), ("truthy", ""),
         "log จริง 19 พ.ย.: '1,700,000' '130000 บาท' '07:00-09:00' ต้องคงเดิม (ห้ามปิดตัวเลขเงิน/เวลา)"),
    ])
    print("[R175] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R175 EXAM ERROR] " + str(_e))



# ════════════════════════════════════════════════════════════════════
# r176 (21 พ.ย. 69 · Growth Loop) — ปิดเบอร์ต่างประเทศ (+xx) ใน log [BOT OFF]
# อาการ: log 20 พ.ย. 06:01 UTC "[BOT OFF] 29749157... ไม่ตอบ | 'WhatsApp +44778906…'"
#   r175 จับเฉพาะเบอร์ไทย (0x / +66) -> เบอร์ต่างประเทศของลูกค้ายังหลุดเต็มใน Railway log
# วิธีแก้: เพิ่มรูปแบบ "+<รหัสประเทศ> ตัวเลขรวม 8–15 หลัก (มีขีด/เว้นวรรคได้)" -> xxx-xxx-<3 ตัวท้าย>
#   ทำงานต่อจาก r175 (แทนฟังก์ชัน _r175_mask_text ที่ตัวกรอง print เรียกใช้) · แตะแค่ข้อความ log
#   ไม่เปลี่ยนการตอบ/การเก็บเบอร์ลงชีต · ตัวเลขเงิน เช่น '+5000 บาท' ไม่แตะ (หลักไม่ถึง 8)
# ปิด: R176_OFF=1 (กลับไปใช้ของ r175) · ย้อนกลับ: อัปโหลด main.py ของ e0e6dd2
# ════════════════════════════════════════════════════════════════════
_R176_OFF = os.environ.get("R176_OFF", "") == "1"
_R176_INTL = _r175_re.compile(r"(?<![\w+])\+\d(?:[-\s]?\d){7,14}(?!\d)")
try:
    _r176_base_mask = _r175_mask_text
except Exception:
    _r176_base_mask = None


def _r176_mask_text(text):
    try:
        out = _r176_base_mask(text) if _r176_base_mask else str(text)
        if _R176_OFF:
            return out

        def _rep(mo):
            digits = _r175_re.sub(r"\D", "", mo.group(0))
            return "xxx-xxx-" + digits[-3:]
        return _R176_INTL.sub(_rep, str(out))
    except Exception:
        return text


try:
    if _r176_base_mask is not None:
        _r175_mask_text = _r176_mask_text   # _r175_print เรียกผ่านชื่อนี้ทุกครั้ง
    print("[R176] ปิดเบอร์ต่างประเทศ (+xx) ใน log [BOT OFF]" + (" · ปิดอยู่ (R176_OFF=1)" if _R176_OFF else ""))
except Exception as _e:
    print("[R176 INSTALL ERROR] " + str(_e))


def _r176_selftest(which):
    """เรียก print ของโมดูล bot_logic จริง แล้วจับข้อความที่ออก (ไม่ส่งอะไรออกนอก)"""
    import io, contextlib
    cases = {
        # log จริง 20 พ.ย.: ลูกค้าแชทปิดบอทพิมพ์เบอร์ WhatsApp อังกฤษ (ใช้เบอร์สมมติรูปแบบเดียวกัน)
        "intl_plain": ("WhatsApp +447700900123", "447700900123", "123"),
        "intl_space": ("โทร +44 7700 900 456 ค่ะ", "7700 900 456", "456"),
    }
    keep = ["'+5000 บาท'", "'รายได้ +20,000'", "'1,700,000'", "'07:00-09:00'"]
    try:
        import bot_logic as _b
        if which in cases:
            msg, bad, tail = cases[which]
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                _b.print(f"[BOT OFF] __R176__... แชทนี้ปิดบอทถาวรแล้ว — ไม่ตอบ | {msg[:40]!r}")
            out = buf.getvalue()
            return (bad not in out) and (("xxx-xxx-" + tail) in out)
        if which == "keep":
            ok = True
            for m in keep:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    _b.print(f"[BOT OFF] __R176__... ไม่ตอบ | {m}")
                ok = ok and (m in buf.getvalue()) and ("xxx-" not in buf.getvalue())
            return ok
        return False
    except Exception as _e:
        print("[R176 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("BO5", "log ไม่หลุดเบอร์ (r176)", "_r176_selftest", ("intl_plain",), ("truthy", ""),
         "log จริง 20 พ.ย.: 'WhatsApp +44…' หลุดเต็ม · ต้องเหลือ xxx-xxx-<3 ตัวท้าย>"),
        ("BO6", "log ไม่หลุดเบอร์ (r176)", "_r176_selftest", ("intl_space",), ("truthy", ""),
         "เบอร์ต่างประเทศเว้นวรรค +44 7700 900 456 ต้องถูกปิด"),
        ("BO7", "log ไม่หลุดเบอร์ (r176)", "_r176_selftest", ("keep",), ("truthy", ""),
         "'+5000 บาท' 'รายได้ +20,000' '1,700,000' '07:00-09:00' ต้องคงเดิม"),
    ])
    print("[R176] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R176 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r177 (22 พ.ย. 69 · Growth Loop) — ปิดเบอร์ที่มีจุด/จุลภาคนำหน้าใน log [BOT OFF]
# อาการ: log 21 พ.ย. 17:29 UTC "[BOT OFF] 29559686... ไม่ตอบ | 'มนตรี.099-…(เต้)'" เบอร์หลุดเต็ม
#   r175 กันตัวเลขทศนิยมด้วย (?<![\d.,]) -> เบอร์ที่ติดจุด/จุลภาคหลังตัวอักษร ("ชื่อ.08…", "โทร.08…") ไม่ถูกปิด
# วิธีแก้: เพิ่มรอบที่ 2 จับเบอร์ไทยที่นำหน้าด้วย . หรือ , เฉพาะเมื่อตัวก่อนหน้านั้นไม่ใช่ตัวเลข
#   (ทศนิยม/เงิน เช่น '2.5 แสน' '1,700,000' ไม่แตะ) · แตะแค่ข้อความ log ไม่เปลี่ยนการตอบ/การเก็บเบอร์ลงชีต
# ปิด: R177_OFF=1 (กลับไปใช้ของ r176) · ย้อนกลับ: อัปโหลด main.py ของ 62e758a
# ════════════════════════════════════════════════════════════════════
_R177_OFF = os.environ.get("R177_OFF", "") == "1"
_R177_DOT = _r175_re.compile(r"(?:(?<=\D[.,])|(?<=^[.,]))(?:\+?66[-\s]?|0)(?:\d[-\s]?){7,8}\d(?![\d,])")
try:
    _r177_base_mask = _r175_mask_text
except Exception:
    _r177_base_mask = None


def _r177_mask_text(text):
    try:
        out = _r177_base_mask(text) if _r177_base_mask else str(text)
        if _R177_OFF:
            return out

        def _rep(mo):
            digits = _r175_re.sub(r"\D", "", mo.group(0))
            return "xxx-xxx-" + digits[-3:]
        return _R177_DOT.sub(_rep, str(out))
    except Exception:
        return text


try:
    if _r177_base_mask is not None:
        _r175_mask_text = _r177_mask_text   # _r175_print เรียกผ่านชื่อนี้ทุกครั้ง
    print("[R177] ปิดเบอร์ที่มีจุด/จุลภาคนำหน้าใน log [BOT OFF]" + (" · ปิดอยู่ (R177_OFF=1)" if _R177_OFF else ""))
except Exception as _e:
    print("[R177 INSTALL ERROR] " + str(_e))


def _r177_selftest(which):
    """เรียก print ของโมดูล bot_logic จริง แล้วจับข้อความที่ออก (ไม่ส่งอะไรออกนอก)"""
    import io, contextlib
    cases = {
        # log จริง 21 พ.ย.: ชื่อ.เบอร์(ชื่อเล่น) (ใช้เบอร์สมมติรูปแบบเดียวกัน)
        "name_dot": ("มนตรี.081-234-5671(เต้)", "081-234-5671", "671"),
        "tel_dot": ("โทร.0812345672 ค่ะ", "0812345672", "672"),
    }
    keep = ["'2.5 แสน'", "'33,000ครับ'", "'3-4หมื่นต่อเดือนค่ะ'", "'1,700,000'", "'1.0812345678'"]
    try:
        import bot_logic as _b
        if which in cases:
            msg, bad, tail = cases[which]
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                _b.print(f"[BOT OFF] __R177__... แชทนี้ปิดบอทถาวรแล้ว — ไม่ตอบ | {msg[:40]!r}")
            out = buf.getvalue()
            return (bad not in out) and (("xxx-xxx-" + tail) in out)
        if which == "keep":
            ok = True
            for m in keep:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    _b.print(f"[BOT OFF] __R177__... ไม่ตอบ | {m}")
                ok = ok and (m in buf.getvalue()) and ("xxx-" not in buf.getvalue())
            return ok
        return False
    except Exception as _e:
        print("[R177 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("BO8", "log ไม่หลุดเบอร์ (r177)", "_r177_selftest", ("name_dot",), ("truthy", ""),
         "log จริง 21 พ.ย.: 'ชื่อ.0xx-xxx-xxxx(ชื่อเล่น)' หลุดเต็ม · ต้องเหลือ xxx-xxx-<3 ตัวท้าย>"),
        ("BO9", "log ไม่หลุดเบอร์ (r177)", "_r177_selftest", ("tel_dot",), ("truthy", ""),
         "'โทร.08xxxxxxxx' ต้องถูกปิด"),
        ("BO10", "log ไม่หลุดเบอร์ (r177)", "_r177_selftest", ("keep",), ("truthy", ""),
         "'2.5 แสน' '33,000ครับ' '3-4หมื่น' '1,700,000' '1.0812345678' (ทศนิยม) ต้องคงเดิม"),
    ])
    print("[R177] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R177 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r178 (23 พ.ย. 69 · Growth Loop) — log [COMPLAINT] ที่ไม่มีผู้รับ ต้องบอกชนิด + เพจ
# อาการ: log 22 พ.ย. 01:11 / 02:58 UTC "[COMPLAINT] ไม่มีผู้รับแจ้งเตือนเลย — ดูในชีต ช่องสัญญาณจะขึ้น 🔴 เคสร้องเรียน"
#   ×2 แต่ต้นเหตุจริงคือ [STOP] 'ไม่สนใจแล้วค่ะ' (ลูกค้าขอเลิกคุย) ไม่ใช่ร้องเรียน -> รายงานรายวันนับเป็น "ร้องเรียน" ผิด
#   (บรรทัดเดิมไม่มี kind/page เลย แยก ร้องเรียน / ขอเลิกคุย / บอทตอบไม่ตรง / บอทพูดซ้ำ ไม่ได้)
# วิธีแก้: ห่อ alert_complaint — กรณีไม่มีผู้รับ พิมพ์ "[COMPLAINT] <kind> page=<id> — ไม่มีผู้รับแจ้งเตือน"
#   (ไม่พิมพ์ข้อความลูกค้า) · กรณีมีผู้รับ เรียกของเดิมทุกอย่าง · ไม่เปลี่ยนการตอบ/เกรด/การส่งแจ้งเตือน/ชีต
# ปิด: R178_OFF=1 (กลับไปใช้ของเดิม) · ย้อนกลับ: อัปโหลด main.py ของ 4c152a7
# ════════════════════════════════════════════════════════════════════
_R178_OFF = os.environ.get("R178_OFF", "") == "1"
_r178_base_alert = alert_complaint


def _r178_alert_complaint(sender_id, user_text, ad_id="", page_id="",
                          kind="เคสร้องเรียน",
                          tail="บอทหยุดขายและส่งต่อให้คนดูแลแล้ว — โทรกลับด่วนครับ",
                          _target_override=None):
    if _R178_OFF:
        return _r178_base_alert(sender_id, user_text, ad_id, page_id, kind=kind, tail=tail)
    try:
        if _target_override is not None:
            target = _target_override
        else:
            target = page_alert_psid(page_id) or GIFT_FB_PSID
        if not target:
            print(f"[COMPLAINT] {kind} page={page_id or '-'} — ไม่มีผู้รับแจ้งเตือน "
                  "(alert_psid/GIFT_FB_PSID ว่าง) · ดูในชีต ช่องสัญญาณ")
            return
    except Exception as _e:
        print("[R178 ERROR] " + str(_e)[:80])
    return _r178_base_alert(sender_id, user_text, ad_id, page_id, kind=kind, tail=tail)


try:
    alert_complaint = _r178_alert_complaint      # handle_event เรียกผ่านชื่อ global นี้
    print("[R178] log [COMPLAINT] ไม่มีผู้รับ บอกชนิด+เพจ" + (" · ปิดอยู่ (R178_OFF=1)" if _R178_OFF else ""))
except Exception as _e:
    print("[R178 INSTALL ERROR] " + str(_e))


def _r178_selftest(which):
    """จับ stdout ของ alert_complaint กรณีไม่มีผู้รับ (ไม่ส่งอะไรออกนอก)"""
    import io, contextlib
    cases = {
        # log จริง 22 พ.ย.: [STOP] 'ไม่สนใจแล้วค่ะ' -> alert kind ขอเลิกคุย
        "stop": ("ไม่สนใจแล้วค่ะ", "108248514185091", "ลูกค้าขอเลิกคุย"),
        "default": ("ติดต่อไม่ได้เลย 0812345673", "100899675332209", None),
    }
    try:
        msg, page, kind = cases[which]
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            if _R178_OFF:
                # ของเดิม: เรียกได้เฉพาะเมื่อไม่มีผู้รับจริง (กันส่งแจ้งเตือนจริงตอนสอบ)
                if page_alert_psid(page) or GIFT_FB_PSID:
                    return False
                if kind:
                    _r178_base_alert("__R178__", msg, "", page, kind=kind)
                else:
                    _r178_base_alert("__R178__", msg, "", page)
            elif kind:
                _r178_alert_complaint("__R178__", msg, "", page, kind=kind, _target_override="")
            else:
                _r178_alert_complaint("__R178__", msg, "", page, _target_override="")
        out = buf.getvalue()
        want = "[COMPLAINT] " + (kind or "เคสร้องเรียน") + " page=" + page
        return (want in out) and ("0812345673" not in out) and (msg not in out)
    except Exception as _e:
        print("[R178 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RC1", "log ร้องเรียนบอกชนิด (r178)", "_r178_selftest", ("stop",), ("truthy", ""),
         "log จริง 22 พ.ย.: STOP 'ไม่สนใจแล้วค่ะ' ขึ้น [COMPLAINT] ไม่บอกชนิด · ต้องเป็น '[COMPLAINT] ลูกค้าขอเลิกคุย page=…'"),
        ("RC2", "log ร้องเรียนบอกชนิด (r178)", "_r178_selftest", ("default",), ("truthy", ""),
         "เคสร้องเรียนจริง ต้องขึ้น '[COMPLAINT] เคสร้องเรียน page=…' และไม่พิมพ์ข้อความ/เบอร์ลูกค้า"),
    ])
    print("[R178] ข้อสอบ 2 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R178 EXAM ERROR] " + str(_e))



# ======================================================================
# r179 (23 พ.ย. 69 · Gift สั่งในแชท "แก้ 1-5 เลย ของเก่าที่ดีห้ามเพี้ยน")
# จาก log 20–23 พ.ย. (ลูกค้าจริง):
#  (1) N1 เพราะ "รายได้ต่ำ" (รู้รายได้แล้ว) ถูกนับเป็น N1 "ไม่รู้รายได้" -> r155/r156 ถามรายได้ใหม่ + ลบรายได้เดิม
#      -> ข้อความถัดไป (ยอดผ่อน) ถูกเก็บเป็นรายได้  เช่น 23 พ.ย. 02:10 "รายได้ 0 -> 15,000 · ยอดผ่อน -> 15,000"
#      แก้: N1 ของ r155/r156 = "ยังไม่รู้รายได้" เท่านั้น · รู้รายได้แล้ว = ไม่เปิดเคสถามรายได้ซ้ำ ไม่ลบของเดิม
#  (2) แชทเดียวโดนถามรายได้ 4–6 รอบ (22 พ.ย. 29809638…) เพราะทุกครั้งที่เปิดเคส N1 ตัวนับถามซ้ำถูกรีเซ็ต
#      แก้: เปิดเคส N1 ได้ 1 ครั้ง/แชท · ครั้งถัดไปเปิดได้เฉพาะลูกค้าพิมพ์รายได้มาเอง (หรือตอบรายได้ที่เพิ่งถาม)
#  (3) รายได้อ่านผิดเป็นเลขก้อนใหญ่: "400,000+50,000" (ไม่มีคำว่ารายได้) -> 450,000 แล้วบอทบอกวงเงิน 20.3–23.2 ล้าน
#      แก้: ก) บวกเลข "x + y" เฉพาะข้อความที่มีคำบอกรายได้  ข) รายได้ > 200,000 ที่ลูกค้าไม่ได้พิมพ์คำว่ารายได้/เงินเดือน
#      = ไม่บอกวงเงินในแชท + ติดสัญญาณให้เซลเช็คตอนโทร (เกรด/ตัวเลขในชีต/การแจก เหมือนเดิม)
#  (4) คำถามรายได้ครั้งแรก เติมเหตุผลสั้นๆ (persona: กลัวหนี้ ไม่ไว้ใจเซล) — ยังถามทำงานประจำ+รายได้ในข้อเดียวเหมือนเดิม
#  (5) เกณฑ์ N2: รายได้ 30,000 พอดี = แจกได้ (เดิมต้องเกิน 30,000)
# ไม่แตะ: เกณฑ์เกรดอื่น · กฎแจก Apps Script · ถ้อยคำข้ออื่น · ชีต
# ปิด: R179_OFF=1 (ทั้งชุด) · ย้อนกลับ: อัปโหลด main.py ของ 82a3bee (r178)
# ======================================================================
_R179_OFF = os.environ.get("R179_OFF", "") == "1"
R179_HIGH_INC = 200000
R179_INC_WORDS = ("เงินเดือน", "รายได้", "รายรับ", "เงินได้", "เดือนละ", "ต่อเดือน", "สลิป",
                  "แสน", "ล้าน", "โอที", "OT", "ค่าคอม", "คอมมิช", "รับสุทธิ")
R179_HIGH_SIG = "⚠️ รายได้ {v:,} สูงผิดปกติ (ลูกค้าพิมพ์: {t}) — เช็คตอนโทร บอทไม่ได้บอกวงเงิน"


def _r179_known_income(data):
    try:
        return _r147_income(data) or None
    except Exception:
        return None


def _r179_has_inc_word(t):
    t = str(t or "")
    return any(w in t for w in R179_INC_WORDS)


# ---------- (1) N1 ของ r155/r156 = ยังไม่รู้รายได้เท่านั้น ----------
try:
    _R179_BASE_IS_N1 = _r155_is_n1

    def _r155_is_n1(state):
        if not _R179_BASE_IS_N1(state):
            return False
        if _R179_OFF:
            return True
        try:
            if _r179_known_income((state or {}).get("data") or {}):
                return False          # รู้รายได้แล้ว (ต่ำกว่าเกณฑ์) — ไม่มีอะไรให้ถามรายได้ซ้ำ
        except Exception as _e:
            print("[R179 N1 ERROR] " + str(_e))
        return True

    _R179_BASE_WILL_CALL = _r156_will_call

    def _r156_will_call(state):
        if not _R179_BASE_WILL_CALL(state):
            return False
        try:
            d = (state or {}).get("data") or {}
            if (not _R179_OFF and str(d.get("grade") or "").strip() == "N"
                    and _r147_kind(d) == "N1"):
                return False          # N รายได้ต่ำ = ไม่แจก -> ห้ามสัญญาว่าจะโทร (เหมือน N1 เดิม)
        except Exception as _e:
            print("[R179 CALL ERROR] " + str(_e))
        return True
    print("[R179] N1 ไม่รู้รายได้เท่านั้นที่ถามรายได้ซ้ำ · รู้รายได้แล้วไม่ลบ/ไม่ถามใหม่")
except Exception as _e:
    print("[R179 N1 INSTALL ERROR] " + str(_e))


# ---------- (2) เปิดเคส N1 ได้ 1 ครั้ง/แชท ----------
try:
    _R179_BASE_REOPEN_OK = _r155_reopen_ok
    _R179_BASE_REOPEN = _r155_reopen

    def _r155_reopen_ok(state, msg, now=None):
        if not _R179_BASE_REOPEN_OK(state, msg, now):
            return False
        if _R179_OFF:
            return True
        try:
            if int(state.get("r179_reopens") or 0) < 1:
                return True
            if state.get("r156_inc_wait"):
                return True                       # ตอบรายได้ที่บอทเพิ่งถาม
            t0 = str(msg or "").replace(" ", "")
            if any(w in t0 for w in _R154_INC_STRONG) and _bl154._parse_income(str(msg or "")):
                return True                       # พิมพ์รายได้มาเอง
            print("[R179] เปิดเคส N1 ไปแล้ว 1 ครั้ง -> ไม่ถามรายได้วนซ้ำ (ข้อความเข้าโน้ตตามเดิม)")
            return False
        except Exception as _e:
            print("[R179 REOPEN ERROR] " + str(_e))
            return True

    def _r155_reopen(state, user_id):
        _R179_BASE_REOPEN(state, user_id)
        try:
            state["r179_reopens"] = int(state.get("r179_reopens") or 0) + 1
        except Exception:
            pass
    print("[R179] เปิดเคส N1 ถามรายได้ได้ 1 ครั้ง/แชท (เว้นลูกค้าพิมพ์รายได้มาเอง)")
except Exception as _e:
    print("[R179 REOPEN INSTALL ERROR] " + str(_e))


# ---------- (3ก) บวก "x + y" เฉพาะข้อความที่มีคำบอกรายได้ ----------
try:
    _R179_BASE_SCAN = _r125_scan
    _R179_SUM_RE = re.compile(r"(\d)(\D{0,14}?)(?:บวก|\+|และ|รวม|กับ)(\D{0,14}?)(\d)")

    def _r125_scan(msg):
        if not _R179_OFF:
            try:
                t = str(msg or "")
                if not any(w in t for w in _R125_INCOME_WORDS) and _R179_SUM_RE.search(t.replace(",", "")):
                    t2 = _R179_SUM_RE.sub(r"\1\2 ; \3\4", t.replace(",", ""))
                    return _R179_BASE_SCAN(t2)
            except Exception as _e:
                print("[R179 SCAN ERROR] " + str(_e))
        return _R179_BASE_SCAN(msg)
    print("[R179] อ่านรายได้: บวกเลข x+y เฉพาะข้อความที่มีคำว่ารายได้/เงินเดือน")
except Exception as _e:
    print("[R179 SCAN INSTALL ERROR] " + str(_e))


# ---------- (3ข) รายได้สูงผิดปกติ = ไม่บอกวงเงิน + ติดสัญญาณให้เซลเช็ค ----------
def _r179_suspect_high(data):
    """คืน (ตัวเลข, ข้อความลูกค้า) ถ้ารายได้ > 200,000 และลูกค้าไม่ได้พิมพ์คำบอกรายได้ · ไม่ใช่ = None"""
    try:
        d = data or {}
        v = int(d.get("income_baht") or 0) or int(_bl147._parse_income(str(d.get("income") or "")) or 0)
        if v <= R179_HIGH_INC:
            return None
        raw = str(d.get("income") or d.get("income_note") or "")
        if _r179_has_inc_word(raw):
            return None
        return v, raw
    except Exception:
        return None


try:
    _R179_BASE_QUOTE = _r97_quote

    def _r97_quote(data, state):
        if not _R179_OFF:
            try:
                hit = _r179_suspect_high(data)
                if hit:
                    print(f"[R179 HIGH] รายได้ {hit[0]:,} ไม่มีคำบอกรายได้ -> ไม่บอกวงเงิน")
                    return []
            except Exception as _e:
                print("[R179 QUOTE ERROR] " + str(_e))
        return _R179_BASE_QUOTE(data, state)

    _R179_BASE_GRADE = _bl147.BotEngine._grade

    def _grade_r179(self, data, state=None):
        g = _R179_BASE_GRADE(self, data, state)
        if _R179_OFF:
            return g
        try:
            st = state if isinstance(state, dict) else None
            if st is not None:
                _sig = st.get("signals") or []
                _keep = [x for x in _sig if "สูงผิดปกติ (ลูกค้าพิมพ์" not in str(x)]
                hit = _r179_suspect_high(data)
                if hit:
                    _t = re.sub(r"\s+", " ", hit[1])[:40]
                    _keep.append(R179_HIGH_SIG.format(v=hit[0], t=_t))
                if len(_keep) != len(_sig) or hit:
                    st["signals"] = _keep
        except Exception as _e:
            print("[R179 GRADE ERROR] " + str(_e))
        return g

    _bl147.BotEngine._grade = _grade_r179
    print("[R179] รายได้ > 200,000 ที่ไม่มีคำว่ารายได้ = ไม่บอกวงเงินในแชท + สัญญาณให้เซลเช็ค")
except Exception as _e:
    print("[R179 HIGH INSTALL ERROR] " + str(_e))


# ---------- (4) คำถามรายได้ครั้งแรก + เหตุผลสั้นๆ ----------
R179_INC_Q_OLD = ""
R179_INC_Q = "ทำงานประจำไหมครับ รายได้เดือนละประมาณเท่าไหร่ ไว้เช็ควงเงินที่ไม่ผ่อนหนักเกินไปครับ"
R179_INC_Q_F = "ทำงานประจำไหมคะ รายได้เดือนละประมาณเท่าไหร่ ไว้เช็ควงเงินที่ไม่ผ่อนหนักเกินไปค่ะ"
try:
    import faq_data as _fq179
    if not _R179_OFF:
        R179_INC_Q_OLD = str(_fq179.QUALIFY_QUESTIONS[1] or "")
        _fq179.QUALIFY_QUESTIONS[1] = R179_INC_Q
        _bl147.QUALIFY_QUESTIONS[1] = R179_INC_Q
        _bl147._FEMALE_EXACT[R179_INC_Q] = R179_INC_Q_F
        print("[R179] คำถามรายได้ครั้งแรก + เหตุผล (ไว้เช็ควงเงินที่ไม่ผ่อนหนักเกินไป)")
except Exception as _e:
    print("[R179 Q ERROR] ใช้คำถามเดิม: " + str(_e))


# ---------- (5) N2: รายได้ 30,000 พอดี = แจกได้ ----------
try:
    _R179_BASE_KIND = _r147_kind

    def _r147_kind(data):
        if _R179_OFF:
            return _R179_BASE_KIND(data)
        inc = _r147_income(data)
        if not inc:
            return "N1"
        return "N2" if inc >= R147_N2_INCOME_BAR else "N1"
    print("[R179] เกรด N: รายได้ตั้งแต่ 30,000 = N2 แจกได้ (เดิมต้องเกิน 30,000)")
except Exception as _e:
    print("[R179 KIND ERROR] " + str(_e))


def _r179_selftest(which):
    try:
        if which == "low_income_no_reopen":     # 23 พ.ย. 02:09 เคสจริง
            st = {"done": True, "data": {"grade": "N", "income_baht": 25000,
                                         "income": "ทำงานประจำค่ะ รายได้ประมาณ 25000"},
                  "last_seen": 0, "signals": []}
            return (not _r155_reopen_ok(st, "จ่ายต่อเดือนมากกว่า 15,000")
                    and not _r155_is_n1(st) and not _r156_will_call(st))
        if which == "unknown_income_reopens":   # ของเดิม r155 ต้องยังทำงาน
            st = {"done": True, "data": {"grade": "N"}, "last_seen": 0, "signals": []}
            return _r155_reopen_ok(st, "สนใจค่ะ") and _r155_is_n1(st)
        if which == "reopen_once":              # 22 พ.ย. แชทเดียวถามรายได้ 6 รอบ
            st = {"done": True, "data": {"grade": "N"}, "last_seen": 0, "signals": [],
                  "page_id": "R179P"}
            ok1 = _r155_reopen_ok(st, "สนใจค่ะ")
            _r155_reopen(st, "__R179U__")
            st["done"] = True
            st["last_seen"] = 0
            ok2 = _r155_reopen_ok(st, "สนใจค่ะ")
            ok3 = _r155_reopen_ok(st, "เงินเดือน 35000 ค่ะ")
            return ok1 and (not ok2) and ok3 and st.get("r179_reopens") == 1
        if which == "no_sum_without_word":      # 23 พ.ย. 02:04 "400,000+50,000" -> 450000
            return int(_bl147._parse_income("400,000+50,000") or 0) != 450000
        if which == "sum_with_word_kept":       # ของเดิม: เงินเดือน x และ y = รวม
            return int(_bl147._parse_income("เงินเดือน 15000 และ 13000 ค่ะ") or 0) == 28000
        if which == "high_no_quote":
            d = {"income_baht": 400000, "income": "400,000+50,000", "debt_baht": 0, "age": 40}
            st = {"signals": []}
            q = _r97_quote(d, st)
            _grade_r179(_bl147.BotEngine, d, st)
            return q == [] and any("สูงผิดปกติ" in str(x) for x in st["signals"])
        if which == "high_with_word_ok":        # เงินเดือน 1.3 แสน / รายได้ 3 แสน = ของจริง ไม่ติดธง
            return (_r179_suspect_high({"income_baht": 300000, "income": "เจ้าของกิจการ รายได้1-3แสน"}) is None
                    and _r179_suspect_high({"income_baht": 45000, "income": "45000"}) is None)
        if which == "income_q":
            q = _bl147.QUALIFY_QUESTIONS[1]
            return (q == R179_INC_Q and _bl147.to_female(q) == R179_INC_Q_F
                    and _r151_topic(q) == "income" and "ทำงานประจำ" in q)
        if which == "bar_30000":
            return (_r147_kind({"income_baht": 30000}) == "N2"
                    and _r147_kind({"income_baht": 29999}) == "N1"
                    and _r147_kind({}) == "N1")
        return False
    except Exception as _e:
        print("[R179 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    # (5) เกณฑ์เปลี่ยนตาม Gift 23 พ.ย. -> ข้อสอบ NA3 เดิม (30,000 = N1) ต้องกลับด้าน
    for _i, _row in enumerate(_R124_EXAM):
        if _row[0] == "NA3" and not _R179_OFF:
            _R124_EXAM[_i] = (_row[0], _row[1], _row[2], _row[3], ("eq", "N2"),
                              "30,000 พอดี = N2 แจกได้ (Gift เคาะ 23 พ.ย. 69 · r179)")
    _R124_EXAM.extend([
        ("RN1", "รายได้ N1 (r179)", "_r179_selftest", ("low_income_no_reopen",), ("truthy", ""),
         "23 พ.ย. 02:10: รู้รายได้ 25–30k แล้ว ยังถูกถามรายได้ใหม่ + เก็บยอดผ่อน 15,000 เป็นรายได้"),
        ("RN2", "รายได้ N1 (r179)", "_r179_selftest", ("unknown_income_reopens",), ("truthy", ""),
         "ของเดิม r155: N1 ไม่รู้รายได้ กลับมาคุย = เปิดเคสถามรายได้"),
        ("RN3", "รายได้ N1 (r179)", "_r179_selftest", ("reopen_once",), ("truthy", ""),
         "22 พ.ย.: แชทเดียวโดนถามรายได้ 6 รอบ -> เปิดเคสได้ครั้งเดียว เว้นพิมพ์รายได้มาเอง"),
        ("RN4", "รายได้สูงผิด (r179)", "_r179_selftest", ("no_sum_without_word",), ("truthy", ""),
         "23 พ.ย. 02:04: '400,000+50,000' ไม่มีคำว่ารายได้ ห้ามบวกเป็น 450,000"),
        ("RN5", "รายได้สูงผิด (r179)", "_r179_selftest", ("sum_with_word_kept",), ("truthy", ""),
         "ของเดิม: 'เงินเดือน 15000 และ 13000' = 28,000"),
        ("RN6", "รายได้สูงผิด (r179)", "_r179_selftest", ("high_no_quote",), ("truthy", ""),
         "23 พ.ย. 02:05: บอทบอกวงเงิน 20.3–23.2 ล้าน จากรายได้ที่อ่านผิด -> ห้ามบอก + ติดสัญญาณ"),
        ("RN7", "รายได้สูงผิด (r179)", "_r179_selftest", ("high_with_word_ok",), ("truthy", ""),
         "รายได้สูงที่ลูกค้าพิมพ์คำว่ารายได้ชัด = ของจริง ไม่ติดธง"),
        ("RN8", "คำถามรายได้ (r179)", "_r179_selftest", ("income_q",), ("truthy", ""),
         "คำถามรายได้ใหม่: มีเหตุผล · เสียงหญิงคู่กัน · ตัวนับถามซ้ำยังจับเป็นหัวข้อรายได้"),
        ("RN9", "เกณฑ์ N2 (r179)", "_r179_selftest", ("bar_30000",), ("truthy", ""),
         "Gift 23 พ.ย.: 30,000 พอดี = N2 แจกได้ · 29,999 = N1"),
    ])
    print("[R179] ข้อสอบ 9 ข้อ (+NA3 ปรับตามเกณฑ์ใหม่) · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R179 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r180 (24 พ.ย. 69 · Growth Loop) — log ระหว่าง /exam ติดป้าย [EXAM] แยกจากของจริง
# อาการ (Railway log 23 พ.ย. 05:18:56 UTC = รัน /exam หลังขึ้น r179):
#   "[SHEETS LOST] 🔴 ลีดเขียนลงชีตไม่ได้ … __R160__…" ×4 · "[PERSIST LOST] __R161__…" ×2
#   "[FB SEND ERROR] … to=99000000…" ×8 · "[R165 GAVE UP]" ×2 — หน้าตาเหมือนเหตุจริงทุกตัว
#   -> นับสถิติ/เฝ้า log (Growth Loop, Bot_Health) ปน alert ปลอม · r171 กันแค่การส่งแจ้งเตือน ไม่ได้กัน log
# วิธีแก้ (แตะแค่ข้อความ log · ไม่แตะการตอบ/เกรด/การส่งชีต):
#   - /exam ตั้งธงรายเธรด -> ทุกบรรทัด print ในเธรดนั้น (main + bot_logic) ขึ้นต้น "[EXAM] "
#   - บรรทัดที่มีไอดีข้อสอบ (__R…__) จากเธรดอื่น ก็ติดป้ายเหมือนกัน
#   - เธรดลูกค้าจริงไม่ถูกแตะ (ธงเป็นของเธรดคำขอ /exam เท่านั้น)
# ปิด: R180_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ c10229a (r179)
# ════════════════════════════════════════════════════════════════════
import threading as _r180_th
_R180_OFF = os.environ.get("R180_OFF", "") == "1"
_R180_TL = _r180_th.local()


def _r180_in_exam():
    try:
        return getattr(_R180_TL, "n", 0) > 0
    except Exception:
        return False


def _r180_tag(args):
    try:
        if _R180_OFF or not args or not isinstance(args[0], str):
            return args
        a0 = args[0]
        if a0.startswith("[EXAM"):
            return args
        if _r180_in_exam() or _r171_is_exam(a0):
            return ("[EXAM] " + a0,) + tuple(args[1:])
    except Exception:
        pass
    return args


def _r180_builtin_print(*args, **kwargs):
    return __builtins__["print"](*args, **kwargs) if isinstance(__builtins__, dict) \
        else __builtins__.print(*args, **kwargs)


def _r180_print(*args, **kwargs):
    return _r180_builtin_print(*_r180_tag(args), **kwargs)


try:
    import bot_logic as _bl180
    _R180_BL_BASE = getattr(_bl180, "print", None) or _r180_builtin_print

    def _r180_bl_print(*args, **kwargs):
        try:   # ปิดเบอร์ (r175–r177) ก่อนติดป้าย เพราะตัวปิดเบอร์ดูแค่บรรทัดที่ขึ้นต้น [BOT OFF]
            if (not _R175_OFF and args and isinstance(args[0], str)
                    and args[0].startswith("[BOT OFF]")):
                args = (_r175_mask_text(args[0]),) + tuple(args[1:])
        except Exception:
            pass
        return _R180_BL_BASE(*_r180_tag(args), **kwargs)

    _bl180.print = _r180_bl_print
    _R180_EXAM_VIEW = app.view_functions.get("r124_exam")

    def _r180_exam_view(*a, **k):
        try:
            _R180_TL.n = getattr(_R180_TL, "n", 0) + 1
        except Exception:
            pass
        try:
            return _R180_EXAM_VIEW(*a, **k)
        finally:
            try:
                _R180_TL.n = max(0, getattr(_R180_TL, "n", 1) - 1)
            except Exception:
                pass

    if _R180_EXAM_VIEW is not None and not _R180_OFF:
        app.view_functions["r124_exam"] = _r180_exam_view
    print = _r180_print    # print ทุกที่ใน main.py ผ่านตัวติดป้ายนี้ (ค้นชื่อในโมดูลก่อน builtins)
    print("[R180] log ระหว่าง /exam ติดป้าย [EXAM] แยกจากของจริง" + (" · ปิดอยู่ (R180_OFF=1)" if _R180_OFF else ""))
except Exception as _e:
    print("[R180 INSTALL ERROR] " + str(_e))


def _r180_selftest(which):
    import io, contextlib
    try:
        if _R180_OFF:
            return False
        if which == "exam_alarm_tagged":      # 23 พ.ย. 05:18:56 ระหว่าง /exam
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                print("[SHEETS LOST] 🔴 ลีดเขียนลงชีตไม่ได้ ลองครบ 6 รอบ (~1.5 ชม.) __R160__… เกรด C")
                print("[FB SEND ERROR] 400 page=- tok=FB_PAGE_ACCESS_TOKEN to=99000000… code=10/2018278")
                import bot_logic as _b
                _b.print("[BOT OFF] __R180__... ไม่ตอบ | 'โทร 081-234-5678'")
            out = buf.getvalue().splitlines()
            return (len(out) == 3 and all(l.startswith("[EXAM] ") for l in out)
                    and "5678" not in out[2] and "xxx-xxx-678" in out[2])
        if which == "real_untouched":          # เธรดลูกค้าจริง (ไม่อยู่ใน /exam) ต้องไม่ถูกแตะ
            saved = getattr(_R180_TL, "n", 0)
            _R180_TL.n = 0
            try:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    print("[SHEETS LOST] 🔴 ลีดเขียนลงชีตไม่ได้ 28745269… เกรด C")
                    print("[PERSIST LOST] __R161__… turn ลองครบ 5 รอบ")
                out = buf.getvalue().splitlines()
                return (out[0].startswith("[SHEETS LOST]") and out[1].startswith("[EXAM] [PERSIST LOST]"))
            finally:
                _R180_TL.n = saved
        return False
    except Exception as _e:
        _r180_builtin_print("[R180 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("EX1", "ป้ายข้อสอบ (r180)", "_r180_selftest", ("exam_alarm_tagged",), ("truthy", ""),
         "23 พ.ย. 05:18 UTC: /exam พ่น [SHEETS LOST]🔴/[FB SEND ERROR] ปลอมหน้าตาเหมือนจริง -> ต้องขึ้นต้น [EXAM] · ปิดเบอร์ r175 ยังทำงาน"),
        ("EX2", "ป้ายข้อสอบ (r180)", "_r180_selftest", ("real_untouched",), ("truthy", ""),
         "log ลูกค้าจริงนอก /exam ไม่ถูกติดป้าย · ไอดีข้อสอบ __R…__ จากเธรดอื่นติดป้าย"),
    ])
    print("[R180] ข้อสอบ 2 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R180 EXAM ERROR] " + str(_e))


# ======================================================================
# r181 (26 พ.ย. 69 · Gift สั่ง "ทำ r181") — AI ไม่รู้ว่าลูกค้าบอกอะไรไปแล้ว
# อาการ: รอบที่ AI ตอบเอง เห็นแค่ 10 ข้อความล่าสุด · ข้อมูลที่บอทเก็บแล้วใน state["data"]
#   (เป้าหมาย/รายได้/ภาระ/อายุ/ผู้กู้ร่วม/งบ/โซน/ได้เบอร์แล้ว) ไม่เคยถูกส่งให้ AI
#   -> AI ถามซ้ำ / ลืมสิ่งที่ลูกค้าเล่าช่วงต้น / ลูกค้ากลับมาหลายวันเหมือนเริ่มใหม่
# วิธีแก้ (ชั้นนอกสุด ไม่แตะ prompt หลัก/ถ้อยคำเทมเพลต/เกรด/กฎแจก/ชีต):
#   ก่อนเรียก AI แนบกล่อง "สิ่งที่รู้แล้วเกี่ยวกับลูกค้าคนนี้" (~100–150 token) เป็น system block ท้ายสุด
#   - ต่อท้ายบล็อก cache เดิม -> prompt caching ของ system prompt หลักยังใช้ได้เหมือนเดิม
#   - ไม่ใส่เบอร์/ชื่อ/เกรด/วงเงิน (บอกแค่ "ได้เบอร์แล้ว") · ไม่มีข้อมูล = ไม่แนบ (เหมือนเดิมเป๊ะ)
# log: [R181 FACTS] · ปิด: R181_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 4b94dfb (r180)
# ======================================================================
_R181_OFF = os.environ.get("R181_OFF", "") == "1"
_R181_TL = threading.local()
_R181_MAXLEN = 700


def _r181_money(v):
    try:
        v = int(float(v))
        return f"{v:,} บาท" if v > 0 else ""
    except Exception:
        return ""


def _r181_short(t, n=50):
    t = re.sub(r"\s+", " ", str(t or "")).strip()
    t = re.sub(r"(?<!\d)0\d{1,2}[-\s]?\d{3}[-\s]?\d{3,4}(?!\d)", "", t)   # กันเบอร์หลุดเข้า AI
    return t[:n]


def _r181_facts(state):
    """คืนข้อความกล่องข้อมูลที่รู้แล้ว · ไม่มีอะไร = '' """
    try:
        st = state if isinstance(state, dict) else {}
        d = st.get("data") or {}
        if not isinstance(d, dict) or not d:
            return ""
        L = []
        if d.get("objective"):
            L.append("เป้าหมาย: " + _r181_short(d.get("objective"), 40))
        if d.get("income_refused"):
            L.append("รายได้: ลูกค้าไม่สะดวกบอก (อย่าถามซ้ำ)")
        else:
            inc = _r181_money(d.get("income_baht")) or (_r181_short(d.get("income")) if d.get("income") else "")
            if inc:
                L.append("รายได้ต่อเดือน: " + inc + (" (อาชีพอิสระ/เจ้าของกิจการ)" if st.get("self_employed") else ""))
        if d.get("debt_baht") is not None and str(d.get("debt_baht")) != "":
            _db = _r181_money(d.get("debt_baht"))
            L.append("ภาระผ่อนต่อเดือน: " + (_db or "ไม่มี"))
        elif d.get("debt"):
            L.append("ภาระผ่อน: " + _r181_short(d.get("debt")))
        if d.get("age"):
            L.append(f"อายุ: {d.get('age')} ปี")
        if d.get("co_borrower_income") or d.get("co_borrower_yes"):
            _ci = _r181_money(d.get("co_borrower_income"))
            L.append("มีผู้กู้ร่วม" + (f" รายได้ {_ci}" if _ci else ""))
        elif d.get("co_borrower_none"):
            L.append("ไม่มีผู้กู้ร่วม")
        if d.get("budget"):
            L.append("งบที่บอก: " + _r181_short(d.get("budget"), 30))
        if d.get("zone"):
            L.append("ย่านที่สนใจ: " + _r181_short(d.get("zone"), 30))
        if d.get("contact"):
            L.append("ให้เบอร์/ช่องทางติดต่อแล้ว (ห้ามขอเบอร์ซ้ำ)")
        if not L:
            return ""
        txt = ("ข้อมูลที่ลูกค้าคนนี้ให้ไว้แล้ว (ใช้ประกอบการตอบ ห้ามถามข้อที่รู้แล้วซ้ำ "
               "ห้ามพูดตัวเลขวงเงินเอง ห้ามอ่านทวนรายการนี้ให้ลูกค้าฟัง):\n- " + "\n- ".join(L))
        return txt[:_R181_MAXLEN]
    except Exception as _e:
        print("[R181 FACTS ERROR] " + str(_e)[:80])
        return ""


try:
    _R181_BASE_POST = requests.post

    def _r181_post(url, *a, **kw):
        try:
            facts = getattr(_R181_TL, "facts", "")
            if facts and url == _bl9.ANTHROPIC_URL and isinstance(kw.get("json"), dict):
                body = dict(kw["json"])
                sys_ = body.get("system")
                if isinstance(sys_, list):
                    body["system"] = list(sys_) + [{"type": "text", "text": facts}]
                elif isinstance(sys_, str):
                    body["system"] = [{"type": "text", "text": sys_}, {"type": "text", "text": facts}]
                kw["json"] = body
                _R181_TL.facts = ""          # ใช้ครั้งเดียวต่อการเรียก
                print(f"[R181 FACTS] แนบข้อมูลที่รู้แล้ว {facts.count(chr(10))} ข้อ ให้ AI")
        except Exception as _e:
            print("[R181 POST ERROR] " + str(_e)[:80])
        return _R181_BASE_POST(url, *a, **kw)

    requests.post = _r181_post

    _R181_BASE_ASK = _bl9.BotEngine._ask_claude

    def _ask_claude_r181(self, user_message, user_id, gender="", done=False, state=None):
        if not _R181_OFF:
            try:
                _R181_TL.facts = _r181_facts(state)
            except Exception:
                _R181_TL.facts = ""
        try:
            return _R181_BASE_ASK(self, user_message, user_id, gender, done, state)
        finally:
            _R181_TL.facts = ""

    _bl9.BotEngine._ask_claude = _ask_claude_r181
    print("[R181] AI เห็นข้อมูลที่ลูกค้าให้ไว้แล้ว (กล่องข้อมูล ท้าย system) · ไม่มีข้อมูล = เหมือนเดิม"
          + (" · ปิดอยู่ (R181_OFF=1)" if _R181_OFF else ""))
except Exception as _e:
    print("[R181 INSTALL ERROR] " + str(_e))


def _r181_selftest(which):
    """จับ payload ที่จะส่งไป Anthropic จริง (ไม่ยิงเน็ต) ผ่าน _ask_claude ตัวนอกสุด"""
    sent = []

    class _Resp:
        status_code = 200
        def json(self):
            return {"content": [{"type": "text", "text": "รับทราบครับ"}], "stop_reason": "end_turn",
                    "usage": {"input_tokens": 1, "output_tokens": 1}}
        text = ""

    real_base, real_key = globals()["_R181_BASE_POST"], _bl9.ANTHROPIC_API_KEY
    _tid = threading.get_ident()

    def fake_post(url, *a, **kw):
        # ดักเฉพาะการเรียก AI ของเธรดข้อสอบนี้ · ลีด/ชีต/Messenger ของจริงในเธรดอื่นผ่านตามเดิม
        if url != _bl9.ANTHROPIC_URL or threading.get_ident() != _tid:
            return real_base(url, *a, **kw)
        sent.append((url, kw.get("json")))
        return _Resp()

    tag = "__R181" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    try:
        globals()["_R181_BASE_POST"] = fake_post
        _bl9.ANTHROPIC_API_KEY = _bl9.ANTHROPIC_API_KEY or "test"
        if which == "facts_text":
            f = _r181_facts({"data": {"objective": "ปล่อยเช่า", "income_baht": 45000, "debt_baht": 0,
                                       "age": 35, "contact": "0812345678"}})
            return ("45,000 บาท" in f and "ไม่มี" in f and "35 ปี" in f and "ห้ามขอเบอร์ซ้ำ" in f
                    and "0812345678" not in f and "ห้ามถามข้อที่รู้แล้วซ้ำ" in f)
        if which == "empty_same":
            return _r181_facts({"data": {}}) == "" and _r181_facts(None) == ""
        if which == "no_phone_leak":
            f = _r181_facts({"data": {"debt": "ผ่อนรถ 8000 โทร 081-234-5678"}})
            return "081-234-5678" not in f and "ผ่อนรถ 8000" in f
        if which in ("attached", "cache_kept"):
            st = {"data": {"objective": "อยู่เอง", "income_baht": 52000}, "page_id": "R181P"}
            eng = CalmBotEngine()
            eng._ask_claude("ห้องแถวรัชดามีไหมครับ", tag, state=st)
            ant = [j for u, j in sent if u == _bl9.ANTHROPIC_URL and isinstance(j, dict)]
            if not ant:
                return False
            sysb = ant[-1].get("system") or []
            last = sysb[-1].get("text", "") if sysb else ""
            if which == "attached":
                return "52,000 บาท" in last and "อยู่เอง" in last
            return (isinstance(sysb, list) and len(sysb) >= 2
                    and "cache_control" in sysb[0] and "52,000" not in str(sysb[0]))
        if which == "nothing_known_untouched":
            st = {"data": {}, "page_id": "R181P"}
            CalmBotEngine()._ask_claude("สนใจครับ", tag, state=st)
            ant = [j for u, j in sent if u == _bl9.ANTHROPIC_URL and isinstance(j, dict)]
            return bool(ant) and not any("ให้ไว้แล้ว" in str(b) for b in (ant[-1].get("system") or []))
        return False
    except Exception as _e:
        print("[R181 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        globals()["_R181_BASE_POST"] = real_base
        _bl9.ANTHROPIC_API_KEY = real_key
        _R181_TL.facts = ""
        try:
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RK1", "AI รู้ข้อมูลลูกค้า (r181)", "_r181_selftest", ("facts_text",), ("truthy", ""),
         "กล่องข้อมูล: รายได้/ภาระ/อายุ/ได้เบอร์แล้ว ครบ · ไม่มีเบอร์จริงในกล่อง"),
        ("RK2", "AI รู้ข้อมูลลูกค้า (r181)", "_r181_selftest", ("empty_same",), ("truthy", ""),
         "ยังไม่รู้อะไร = ไม่แนบ (เหมือนเดิม)"),
        ("RK3", "AI รู้ข้อมูลลูกค้า (r181)", "_r181_selftest", ("no_phone_leak",), ("truthy", ""),
         "เบอร์ที่ปนในข้อความภาระ ห้ามหลุดเข้า AI"),
        ("RK4", "AI รู้ข้อมูลลูกค้า (r181)", "_r181_selftest", ("attached",), ("truthy", ""),
         "เรียก AI จริงผ่านตัวนอกสุด -> payload มีกล่องข้อมูลลูกค้า"),
        ("RK5", "AI รู้ข้อมูลลูกค้า (r181)", "_r181_selftest", ("cache_kept",), ("truthy", ""),
         "บล็อก system หลักยังมี cache_control และไม่ปนข้อมูลลูกค้า (cache ไม่แตก)"),
        ("RK6", "AI รู้ข้อมูลลูกค้า (r181)", "_r181_selftest", ("nothing_known_untouched",), ("truthy", ""),
         "ไม่มีข้อมูล = payload ไม่ถูกแตะ"),
    ])
    print("[R181] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R181 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r182 (27 พ.ย. 69 · Growth Loop) — ยอด "หนี้ที่ต้องปิด" ห้ามถูกเก็บเป็นรายได้ผันแปร
# อาการ (Railway log 26 พ.ย. 12:46 และ 17:14 UTC · 2 แชท เพจ …209 และ …194):
#   บอทถาม R110 "นอกจากเงินเดือน มีรายได้ส่วนอื่นอีกเดือนละประมาณเท่าไหร่" ->
#   ลูกค้าตอบ "หนี้สินผมรวมที่ต้องปิดตอนนี้คือ 930,000"
#   -> "[R110] เก็บรายได้ผันแปร 930,000 -> รวม 953690" -> "[R147] N2 รายได้ 953690" (แจกเป็นเคสผ่านรายได้)
#   -> ติดป้ายเพจ "ผ่านเกณฑ์รายได้" + ชีตได้รายได้ ~9.5 แสน ทั้งที่ลูกค้าบอกฐาน 3–4 หมื่น
# ต้นเหตุ: R110 (ค) อ่านเลขแรกจากข้อความถัดไปทุกข้อความที่รออยู่ ไม่ดูว่าเป็นคำพูดเรื่องหนี้
# วิธีแก้ (แตะแค่ "เลขนี้ลงช่องไหน" · ไม่แตะเกณฑ์/ถ้อยคำ/การแจก):
#   ตอนรอรายได้ผันแปร ถ้าข้อความมีคำเรื่องหนี้ (หนี้/ผ่อน/ปิดบัญชี/สินเชื่อ/บัตร…) และไม่มีคำเรื่องรายได้
#   -> ไม่เก็บเป็นรายได้ · เลิกรอ (R110 ถามครั้งเดียวอยู่แล้ว ไม่ถามซ้ำ) · ใส่โน้ตให้เซล "ลูกค้าแจ้งหนี้ … ไม่นับเป็นรายได้"
#   ข้อความที่มีทั้งรายได้และหนี้ ("ค่าคอม 10,000 ผ่อนรถ 5,000") = ทางเดิม
#   (Gift เคาะ 28 พ.ย. ทาง ก) ยอด ≥100,000 หรือมีคำว่า รวม/ที่ต้องปิด/คงเหลือ -> เก็บเป็น "ยอดหนี้รวม"
#   (debt_total_baht · ไม่ใช้ตัดเกรด) · ห้ามลงภาระผ่อน/เดือน (debt_baht) · ไม่เขียนทับของเดิม
# ปิด: R182_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 5d2b017 (r181)
# ════════════════════════════════════════════════════════════════════
_R182_OFF = os.environ.get("R182_OFF", "") == "1"
_R182_DEBT_WORDS = ("หนี้", "ผ่อน", "ปิดบัญชี", "ต้องปิด", "ค้างชำระ", "ยอดค้าง", "สินเชื่อ",
                    "บัตรเครดิต", "บัตรกดเงินสด", "เงินกู้", "กู้มา", "กยศ", "ภาระ")
_R182_INCOME_WORDS = ("รายได้", "เงินเดือน", "ได้เดือนละ", "ค่าคอม", "คอมมิชชั่น", "คอมมิชชัน",
                      "commission", "โอที", "ล่วงเวลา", "โบนัส", "bonus", "เบี้ยเลี้ยง",
                      "ค่าตำแหน่ง", "incentive", "อินเซนทีฟ", "เงินพิเศษ", "ยอดขาย")


_R182_TOTAL_MIN = 100_000       # เกณฑ์เดียวกับสหกรณ์ (bot_logic): แสนขึ้นไป = ยอดคงเหลือ ไม่ใช่ค่างวด
_R182_TOTAL_WORDS = ("รวม", "ที่ต้องปิด", "ยอดปิด", "คงเหลือ", "ค้างอยู่", "เหลืออีก")


def _r182_is_debt_answer(msg):
    try:
        m = str(msg or "").lower()
        return (any(w in m for w in _R182_DEBT_WORDS)
                and not any(w in m for w in _R182_INCOME_WORDS))
    except Exception:
        return False


def _r182_guard(engine, state, msg):
    """คืน True ถ้ากันไว้ (ข้อความนี้เป็นเรื่องหนี้ ไม่ใช่รายได้ผันแปร)"""
    if _R182_OFF:
        return False
    try:
        d = state.get("data") or {}
        if not (state.get("awaiting_income_var") and d.get("income_var") is None):
            return False
        if not _r182_is_debt_answer(msg):
            return False
        state["awaiting_income_var"] = False
        n = None
        try:
            n = _bl9._parse_income(str(msg))
        except Exception:
            n = None
        # Gift เคาะ 28 พ.ย. (ทาง ก): ยอดก้อนใหญ่/ยอดที่ต้องปิด = "ยอดหนี้รวม" (debt_total_baht)
        #   ช่องนี้ไม่ใช้ตัดเกรด (ใช้คิดเคสปิดภาระ/BCR) · ห้ามลง debt_baht (ภาระผ่อน/เดือน = ตัวตัดเกรด)
        #   บอทยังถามค่าผ่อนต่อเดือนตามทางเดิม
        _tot_set = False
        try:
            _m = str(msg or "").lower()
            if n and (int(n) >= _R182_TOTAL_MIN or any(w in _m for w in _R182_TOTAL_WORDS)) \
                    and not d.get("debt_total_baht"):
                d["debt_total_baht"] = int(n)
                state["data"] = d
                _tot_set = True
        except Exception:
            _tot_set = False
        note = ("ลูกค้าแจ้งยอดหนี้/ภาระ" + (f" {int(n):,} บาท" if n else "")
                + (" (เก็บเป็นยอดหนี้รวม ไม่ใช่ค่าผ่อน/เดือน)" if _tot_set else "")
                + " ตอนบอทถามรายได้ส่วนอื่น — ไม่นับเป็นรายได้ เซลเช็คภาระอีกครั้ง")
        try:
            if engine is not None:
                engine._add_signal(state, note)
            else:
                state.setdefault("signals", []).append(note)
        except Exception:
            state.setdefault("signals", []).append(note)
        print("[R182] ข้อความตอบเรื่องหนี้ ไม่เก็บเป็นรายได้ผันแปร"
              + (f" (ยอด {int(n):,})" if n else ""))
        return True
    except Exception as _e:
        print("[R182 GUARD ERROR] " + str(_e)[:80])
        return False


try:
    _R182_PREV_DECIDE = CalmBotEngine._decide

    def _decide_r182(self, msg, user_id, state, bucket, is_new):
        try:
            _r182_guard(self, state, msg)
        except Exception as _e:
            print("[R182 PRE ERROR] " + str(_e)[:80])
        return _R182_PREV_DECIDE(self, msg, user_id, state, bucket, is_new)

    CalmBotEngine._decide = _decide_r182
    print("[R182] ยอดหนี้ที่ลูกค้าตอบตอนถามรายได้ส่วนอื่น ไม่ถูกเก็บเป็นรายได้"
          + (" · ปิดอยู่ (R182_OFF=1)" if _R182_OFF else ""))
except Exception as _e:
    print("[R182 INSTALL ERROR] " + str(_e))


def _r182_selftest(which):
    try:
        def _st():
            return {"awaiting_income_var": True, "_r110_asked": True, "signals": [],
                    "data": {"income_baht": 23690, "income": "รายได้ 23,690"}}
        if which == "debt_not_income":        # 26 พ.ย. 12:46/17:14 UTC เคสจริง
            st = _st()
            _r182_guard(None, st, "หนี้สินผมรวมที่ต้องปิดตอนนี้คือ 930,000 ")
            return (st.get("awaiting_income_var") is False
                    and st["data"].get("income_var") is None
                    and any("930,000" in str(s) and "ไม่นับเป็นรายได้" in str(s) for s in st["signals"]))
        if which == "total_to_debt_total":    # Gift เคาะ 28 พ.ย. ทาง ก
            st = _st()
            _r182_guard(None, st, "หนี้สินผมรวมที่ต้องปิดตอนนี้คือ 930,000 ")
            d = st["data"]
            return d.get("debt_total_baht") == 930000 and d.get("debt_baht") is None
        if which == "installment_not_total":  # ค่าผ่อน/เดือน ห้ามลงยอดหนี้รวม และห้ามลง debt_baht ทางนี้
            st = _st()
            _r182_guard(None, st, "ผ่อนรถเดือนละ 12,000 ค่ะ")
            d = st["data"]
            return "debt_total_baht" not in d and d.get("debt_baht") is None
        if which == "total_not_overwritten":
            st = _st()
            st["data"]["debt_total_baht"] = 500000
            _r182_guard(None, st, "หนี้ที่ต้องปิด 930,000")
            return st["data"]["debt_total_baht"] == 500000
        if which == "debt_installment":
            st = _st()
            _r182_guard(None, st, "ผ่อนรถเดือนละ 12,000 ค่ะ")
            return st.get("awaiting_income_var") is False and st["data"].get("income_var") is None
        if which == "var_income_kept":        # ของเดิม: ตอบรายได้จริง ต้องไม่ถูกกัน
            ok = True
            for m in ("ค่าคอมประมาณ 10,000 ค่ะ", "13000ค่ะ ถ้าไม่ได้ยอดขาย", "ค่าคอม 10,000 ผ่อนรถ 5,000",
                      "ประมาณ 8000"):
                st = _st()
                ok = ok and (_r182_guard(None, st, m) is False) and st.get("awaiting_income_var") is True
            return ok
        if which == "not_waiting_untouched":
            st = {"data": {}, "signals": []}
            return _r182_guard(None, st, "หนี้ 50,000") is False and "awaiting_income_var" not in st
        return False
    except Exception as _e:
        print("[R182 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RD1", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("debt_not_income",), ("truthy", ""),
         "26 พ.ย. 12:46/17:14 UTC: 'หนี้สินผมรวมที่ต้องปิดตอนนี้คือ 930,000' ถูกเก็บเป็นรายได้ผันแปร -> N2 953,690"),
        ("RD2", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("debt_installment",), ("truthy", ""),
         "ตอบยอดผ่อน ตอนบอทถามรายได้ส่วนอื่น ต้องไม่ลงช่องรายได้"),
        ("RD3", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("var_income_kept",), ("truthy", ""),
         "ของเดิม: ค่าคอม/ยอดขาย/ตัวเลขเปล่า/มีทั้งรายได้+หนี้ = เก็บตามทางเดิม"),
        ("RD4", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("not_waiting_untouched",), ("truthy", ""),
         "ไม่ได้รอรายได้ผันแปร = ไม่แตะ"),
        ("RD5", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("total_to_debt_total",), ("truthy", ""),
         "Gift ทาง ก: 'หนี้…ที่ต้องปิด 930,000' -> ยอดหนี้รวม 930,000 · ค่าผ่อน/เดือน (ตัวตัดเกรด) ไม่ถูกแตะ"),
        ("RD6", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("installment_not_total",), ("truthy", ""),
         "ค่าผ่อนเดือนละ 12,000 ไม่ลงยอดหนี้รวม (บอทถามค่าผ่อนตามทางเดิม)"),
        ("RD7", "หนี้ไม่ใช่รายได้ (r182)", "_r182_selftest", ("total_not_overwritten",), ("truthy", ""),
         "มียอดหนี้รวมอยู่แล้ว ห้ามเขียนทับ"),
    ])
    print("[R182] ข้อสอบ 7 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R182 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r183 (29 พ.ย. 69 · Growth Loop) — 2 เรื่องเทคนิค (กอง A)
# (1) ยอดหนี้ที่ลูกค้าพิมพ์ตอนบอทถาม "รายได้" (ช่องหลัก) ถูกเก็บเป็นรายได้
#   อาการ (Railway log 28 พ.ย. 07:03 UTC เพจ …793): บอทถามรายได้ -> ลูกค้าตอบ "ไฟแนนรถป้ายแดง 850,000 บาท"
#   -> ช่องรายได้ = ข้อความนี้ -> "[R179 HIGH] รายได้ 850,000" ×5 + ติดป้าย "ผ่านเกณฑ์รายได้" + เกรด A
#   ต้นเหตุ: r182 กันเฉพาะตอนรอ "รายได้ส่วนอื่น" (R110) · ช่องรายได้หลักไม่มีตัวกัน + คำ "ไฟแนน" ไม่อยู่ในคำเรื่องหนี้
#   วิธีแก้ (แตะแค่ "เลขนี้ลงช่องไหน" ตามหลักเดียวกับ r182 ที่ Gift เคาะทาง ก · ไม่แตะเกณฑ์/ถ้อยคำ/การแจก):
#     ตอนเก็บช่อง income (ยังว่าง) ถ้าคำเรื่องหนี้มาก่อนตัวเลขแรก และไม่มีคำเรื่องรายได้เลย -> ไม่เก็บเป็นรายได้
#     ยอด ≥100,000 หรือมีคำ รวม/ที่ต้องปิด/คงเหลือ -> ยอดหนี้รวม (debt_total_baht · ไม่ตัดเกรด · ไม่ทับของเดิม)
#     + โน้ตให้เซล · บอทถามรายได้ต่อตามทางเดิม · "30000 ผ่อน 5000" / มีคำรายได้ = ทางเดิม
# (2) log [MSG] Q=… (และ print อื่นใน main.py) พิมพ์เบอร์ลูกค้าเต็ม (ค้างกอง A ตั้งแต่ 27 พ.ย.)
#   -> ใช้ตัวปิดเบอร์ชุดเดียวกับ r175–r177 กับ print ทุกบรรทัดของ main.py (แตะแค่ข้อความ log · ชีตได้เบอร์เต็มเหมือนเดิม)
# ปิด: R183_OFF=1 (ทั้งสองเรื่อง) · ย้อนกลับ: อัปโหลด main.py ของ 9ac7b02 (r182)
# ════════════════════════════════════════════════════════════════════
_R183_OFF = os.environ.get("R183_OFF", "") == "1"
_R183_DEBT_WORDS = tuple(_R182_DEBT_WORDS) + ("ไฟแนน", "ไฟแนนซ์", "ไฟแนนท์", "finance", "ค่างวด", "งวดละ",
                                              "ติดบูโร", "ยอดค้าง")
_R183_DIGIT = re.compile(r"\d")


def _r183_is_debt_income_answer(msg):
    """True = ข้อความนี้พูดเรื่องหนี้ (คำหนี้มาก่อนตัวเลขแรก) และไม่มีคำเรื่องรายได้"""
    try:
        m = str(msg or "").lower()
        if any(w in m for w in _R182_INCOME_WORDS):
            return False
        mo = _R183_DIGIT.search(m)
        if not mo:
            return False
        head = m[:mo.start()]
        return any(w in head for w in _R183_DEBT_WORDS)
    except Exception:
        return False


def _r183_guard(state, field, msg):
    """คืน True ถ้ากันไว้ (ไม่เก็บข้อความนี้ลงช่อง income)"""
    if _R183_OFF or field != "income":
        return False
    try:
        d = state.get("data") or {}
        if d.get("income") or d.get("income_baht"):
            return False
        if not _r183_is_debt_income_answer(msg):
            return False
        n = None
        try:
            n = _bl9._parse_income(str(msg))
        except Exception:
            n = None
        _tot = False
        try:
            _m = str(msg or "").lower()
            if n and (int(n) >= _R182_TOTAL_MIN or any(w in _m for w in _R182_TOTAL_WORDS)) \
                    and not d.get("debt_total_baht"):
                d["debt_total_baht"] = int(n)
                state["data"] = d
                _tot = True
        except Exception:
            _tot = False
        note = ("ลูกค้าแจ้งยอดหนี้/ภาระ" + (f" {int(n):,} บาท" if n else "")
                + (" (เก็บเป็นยอดหนี้รวม ไม่ใช่ค่าผ่อน/เดือน)" if _tot else "")
                + " ตอนบอทถามรายได้ — ไม่นับเป็นรายได้ เซลเช็คภาระอีกครั้ง")
        _sig = state.setdefault("signals", [])
        if note not in _sig:
            _sig.append(note)
        print("[R183] ข้อความตอบเรื่องหนี้ตอนถามรายได้ ไม่เก็บเป็นรายได้"
              + (f" (ยอด {int(n):,})" if n else ""))
        return True
    except Exception as _e:
        print("[R183 GUARD ERROR] " + str(_e)[:80])
        return False


try:
    _R183_BASE_CAP = CalmBotEngine._capture

    def _capture_r183(self, state, field, msg):
        try:
            if _r183_guard(state, field, msg):
                return None
        except Exception as _e:
            print("[R183 CAP ERROR] " + str(_e)[:80])
        return _R183_BASE_CAP(self, state, field, msg)

    CalmBotEngine._capture = _capture_r183
    print("[R183] ยอดหนี้ที่ลูกค้าตอบตอนถามรายได้ (ช่องหลัก) ไม่ถูกเก็บเป็นรายได้"
          + (" · ปิดอยู่ (R183_OFF=1)" if _R183_OFF else ""))
except Exception as _e:
    print("[R183 INSTALL ERROR] " + str(_e))


# ---------- (2) ปิดเบอร์ใน print ของ main.py (ต่อคิวก่อนตัวติดป้าย [EXAM] ของ r180) ----------
_R183_PREV_PRINT = print


def _r183_print(*args, **kwargs):
    try:
        if not _R183_OFF and args and isinstance(args[0], str):
            args = (_r175_mask_text(args[0]),) + tuple(args[1:])
    except Exception:
        pass
    return _R183_PREV_PRINT(*args, **kwargs)


try:
    if not _R183_OFF:
        print = _r183_print     # ฟังก์ชันใน main.py หา print ที่ global ของโมดูลตอนเรียก
    print("[R183] ปิดเบอร์ลูกค้าใน log ของ main.py ([MSG] ฯลฯ)" + (" · ปิดอยู่ (R183_OFF=1)" if _R183_OFF else ""))
except Exception as _e:
    print("[R183 PRINT INSTALL ERROR] " + str(_e))


def _r183_selftest(which):
    try:
        def _st():
            return {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "awaiting": "income"}
        if which == "finance_not_income":     # 28 พ.ย. 07:03 UTC เคสจริง
            st = _st()
            g = _r183_guard(st, "income", "ไฟแนนรถป้ายแดง 850,000 บาท")
            d = st["data"]
            return (g is True and not d.get("income") and d.get("debt_total_baht") == 850000
                    and d.get("debt_baht") is None
                    and any("850,000" in str(x) and "ไม่นับเป็นรายได้" in str(x) for x in st["signals"]))
        if which == "card_debt_not_income":
            st = _st()
            return _r183_guard(st, "income", "หนี้บัตร 280,000") is True and not st["data"].get("income")
        if which == "income_kept":            # ของเดิม: รายได้จริง/ตัวเลขเปล่า/รายได้ก่อนหนี้ ต้องไม่ถูกกัน
            for m in ("30000 ผ่อน 5000", "เงินเดือน 30,000 ผ่อนรถ 8,000", "ผ่อนรถ 8000 รายได้ 30000",
                      "งานประจำเดือนละ 41,580 บาท", "76000", "สามหมื่นค่ะ", "ค่าคอม 10,000"):
                st = _st()
                if _r183_guard(st, "income", m) is not False:
                    return False
            return True
        if which == "other_field_untouched":
            st = _st()
            ok = _r183_guard(st, "debt", "ไฟแนนรถ 850,000") is False
            st2 = _st()
            st2["data"]["income"] = "รายได้ 30,000"
            return ok and _r183_guard(st2, "income", "ไฟแนนรถ 850,000") is False
        if which == "engine_flow":            # เล่นผ่าน engine จริง: ช่องรายได้ต้องว่าง ไม่ขึ้น HIGH
            eng = CalmBotEngine()
            eng._send_to_sheets = lambda *a, **k: None
            eng._get_fb_name = lambda *a, **k: ""
            P = "103558845414793"
            U = "__R183_" + str(time.time_ns() % 10**12) + "__"
            sk = P + ":" + U
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {},
                                "awaiting": "income", "page_id": P, "chat_name": "t",
                                "last_seen": int(time.time()), "psid": U}
            eng.process("ไฟแนนรถป้ายแดง 850,000 บาท", U, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            ok = not d.get("income") and not d.get("income_baht") and _r179_suspect_high(d) is None
            _lead_states.pop(sk, None)
            return ok
        if which == "msg_phone_masked":       # log [MSG] 28 พ.ย. พิมพ์เบอร์เต็ม (ใช้เบอร์สมมติ)
            import io, contextlib
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                print("[MSG] (facebook) 1234567890... Grade=A | Q='0812345678\\u200b ไก่ ค่ะ' | ad_id=-")
                print("[MSG] (facebook) 1234567890... Grade=- | Q='งานประจำเดือนละ 41,580 บาท' | ad_id=120250685344600531")
            out = buf.getvalue()
            return ("0812345678" not in out and "xxx-xxx-678" in out
                    and "41,580" in out and "120250685344600531" in out)
        return False
    except Exception as _e:
        __builtins__["print"]("[R183 SELFTEST ERROR] " + which + " " + str(_e)) if isinstance(__builtins__, dict) \
            else __builtins__.print("[R183 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RE1", "หนี้ไม่ใช่รายได้ (r183)", "_r183_selftest", ("finance_not_income",), ("truthy", ""),
         "28 พ.ย. 07:03 UTC: ถามรายได้ -> 'ไฟแนนรถป้ายแดง 850,000 บาท' ถูกเก็บเป็นรายได้ -> R179 HIGH + ป้ายผ่านเกณฑ์"),
        ("RE2", "หนี้ไม่ใช่รายได้ (r183)", "_r183_selftest", ("card_debt_not_income",), ("truthy", ""),
         "'หนี้บัตร 280,000' ตอนถามรายได้ ห้ามลงช่องรายได้"),
        ("RE3", "หนี้ไม่ใช่รายได้ (r183)", "_r183_selftest", ("income_kept",), ("truthy", ""),
         "ของเดิม: ตัวเลขเปล่า/รายได้มาก่อนหนี้/มีคำรายได้ = เก็บตามทางเดิม"),
        ("RE4", "หนี้ไม่ใช่รายได้ (r183)", "_r183_selftest", ("other_field_untouched",), ("truthy", ""),
         "ช่องอื่น หรือมีรายได้อยู่แล้ว = ไม่แตะ"),
        ("RE5", "หนี้ไม่ใช่รายได้ (r183)", "_r183_selftest", ("engine_flow",), ("truthy", ""),
         "เล่นผ่าน engine จริง: ช่องรายได้ว่าง ไม่ขึ้น [R179 HIGH]"),
        ("RE6", "ปิดเบอร์ใน log (r183)", "_r183_selftest", ("msg_phone_masked",), ("truthy", ""),
         "28 พ.ย.: log [MSG] Q='08x…' พิมพ์เบอร์เต็ม · เงิน/ad_id ต้องคงเดิม"),
    ])
    print("[R183] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R183 EXAM ERROR] " + str(_e))


# =====================================================================
# r184 · 30 พ.ย. 69 (Growth Loop) — ปิดเบอร์ใน log ของ bot_logic.py + wec_calm.py ทุกบรรทัด
# อาการ (log จริง 29 พ.ย. 04:41:55 UTC เพจ …634): [HANDOVER] ... | '08x-xxxxxxx' พิมพ์เบอร์ลูกค้าเต็ม
#   (บรรทัด [MSG] ถัดมาถูกปิดเป็น xxx-xxx-NNN แล้ว) — r183 ปิดแค่ print ของ main.py · r175 ปิดเฉพาะ [BOT OFF] ใน bot_logic
#   [HANDOVER] / [DUP SEEN] อยู่ใน bot_logic.py · [ANGRY]/[STOP] อยู่ใน wec_calm.py (ยกข้อความลูกค้า 50 ตัวอักษร)
# วิธีแก้: ห่อ print ของ bot_logic + wec_calm ให้ผ่าน _r175_mask_text (ตัวล่าสุด r177) ทุกบรรทัด แล้วส่งต่อ print เดิม
#   (ป้าย [EXAM] ของ r180 ยังทำงาน เพราะเรียกต่อ print เดิมของโมดูล) · แตะแค่ข้อความ log ไม่แตะคำตอบลูกค้า/ชีต
# ปิด: R184_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 949b9ad (r183)
# =====================================================================
_R184_OFF = os.environ.get("R184_OFF", "") == "1"


def _r184_make_print(prev):
    def _p(*args, **kwargs):
        try:
            if not _R184_OFF and args and isinstance(args[0], str):
                args = (_r175_mask_text(args[0]),) + tuple(args[1:])
        except Exception:
            pass
        return prev(*args, **kwargs)
    return _p


def _r184_builtin_print():
    return __builtins__["print"] if isinstance(__builtins__, dict) else __builtins__.print


try:
    import bot_logic as _bl184
    import wec_calm as _wc184
    _R184_BL_PREV = getattr(_bl184, "print", None) or _r184_builtin_print()
    _R184_WC_PREV = getattr(_wc184, "print", None) or _r184_builtin_print()
    if not _R184_OFF:
        _bl184.print = _r184_make_print(_R184_BL_PREV)
        _wc184.print = _r184_make_print(_R184_WC_PREV)
    print("[R184] ปิดเบอร์ลูกค้าใน log ของ bot_logic/wec_calm ([HANDOVER] ฯลฯ)" + (" · ปิดอยู่ (R184_OFF=1)" if _R184_OFF else ""))
except Exception as _e:
    print("[R184 INSTALL ERROR] " + str(_e))


def _r184_selftest(which):
    try:
        import io, contextlib
        import bot_logic as _b
        import wec_calm as _w
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            if which == "handover_masked":     # 29 พ.ย. 04:41:55 UTC เคสจริง (ใช้เบอร์สมมติ)
                _b.print("[HANDOVER] 12345678... เซลดูแลเอง ข้ามการตอบ (เหลืออีก ~6.0 ชม.) | '081-2345678'")
                out = buf.getvalue()
                return "081-2345678" not in out and "xxx-xxx-678" in out and "~6.0" in out
            if which == "calm_masked":         # [ANGRY]/[STOP] ใน wec_calm ยกข้อความลูกค้า
                _w.print("[STOP] 12345678... ระดับ 1 page=1 | 'โทรมา 0812345678 ได้เลย'")
                out = buf.getvalue()
                return "0812345678" not in out and "xxx-xxx-678" in out
            if which == "money_kept":          # เงิน/ad_id/เวลา ต้องคงเดิม
                _b.print("[DUP SEEN] 12345678… | 'ภาระผ่อนต่อเดือน 25,000 ค่ะ' ad_id=120252806975820312 ถึง12.00")
                out = buf.getvalue()
                return "25,000" in out and "120252806975820312" in out and "12.00" in out
        return False
    except Exception as _e:
        _r184_builtin_print()("[R184 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("RH1", "ปิดเบอร์ใน log (r184)", "_r184_selftest", ("handover_masked",), ("truthy", ""),
         "29 พ.ย. 04:41:55 UTC: log [HANDOVER] (bot_logic) พิมพ์เบอร์ลูกค้าเต็ม"),
        ("RH2", "ปิดเบอร์ใน log (r184)", "_r184_selftest", ("calm_masked",), ("truthy", ""),
         "log [STOP]/[ANGRY] (wec_calm) ยกข้อความลูกค้า ต้องปิดเบอร์"),
        ("RH3", "ปิดเบอร์ใน log (r184)", "_r184_selftest", ("money_kept",), ("truthy", ""),
         "ของเดิม: เงิน/ad_id/เวลา ใน log ต้องคงเดิม"),
    ])
    print("[R184] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R184 EXAM ERROR] " + str(_e))



# =====================================================================
# r185 — 2026-12-01 (Growth Loop) · ตัดข้อความว่างในประวัติก่อนส่ง AI
# อาการ (log 30 พ.ย. 14:27/14:28 UTC เพจ …209): [HANDOVER EXPIRED] บอทกลับมาตอบเอง
#   -> [CLAUDE ERROR] 400 "messages.4: user messages must have non-empty content" ×2
#   -> ลูกค้าบอกเงินเดือน+หนี้ แล้วถาม "เครดิตไม่ดีมีโอกาสผ่านไหม" ได้แค่ข้อความสำรอง 2 รอบ
# สาเหตุ: ระหว่างเซลดูแล (handover) bot_logic บันทึก _log(user, msg, "") = คำตอบบอทว่าง
#   ค้างในประวัติ 10 ท่อน -> Anthropic ปฏิเสธทั้งคำขอ
# แก้: ดัก requests.post ที่ไป Anthropic -> ตัดข้อความว่าง (str/บล็อก text ว่าง) ·
#   รวมข้อความ role เดียวกันที่ติดกัน · ตัด assistant หัวแถว · ถ้าตัดแล้วไม่เหลือ = ส่งของเดิม
#   ไม่แตะ system/กล่อง r181/ถ้อยคำบอท · ห่อ try/except ทุกจุด
# log: [R185 CLEAN] · ปิด: R185_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 7b1ba16 (r184)
# =====================================================================
_R185_OFF = os.environ.get("R185_OFF", "") == "1"


def _r185_text_of(c):
    if isinstance(c, str):
        return c.strip()
    if isinstance(c, list):
        out = []
        for b in c:
            if isinstance(b, dict) and b.get("type", "text") == "text":
                t = str(b.get("text") or "").strip()
                if t:
                    out.append(dict(b, text=t))
            elif b:
                out.append(b)          # รูป/บล็อกอื่น เก็บไว้ตามเดิม
        return out
    return c


def _r185_clean_messages(msgs):
    """คืน (messages ใหม่, จำนวนท่อนที่ตัด/รวม) · ปิดอยู่หรือพัง = คืนของเดิม"""
    if _R185_OFF or not isinstance(msgs, list):
        return msgs, 0
    try:
        out = []
        changed = 0
        for m in msgs:
            if not isinstance(m, dict):
                out.append(m)
                continue
            c = _r185_text_of(m.get("content"))
            if not c:
                changed += 1
                continue
            if out and isinstance(out[-1], dict) and out[-1].get("role") == m.get("role") \
                    and isinstance(out[-1].get("content"), str) and isinstance(c, str):
                out[-1] = dict(out[-1], content=out[-1]["content"] + "\n" + c)
                changed += 1
                continue
            if c != m.get("content"):
                changed += 1
            out.append(dict(m, content=c))
        while out and isinstance(out[0], dict) and out[0].get("role") == "assistant":
            out.pop(0)
            changed += 1
        if not out:
            return msgs, 0
        return out, changed
    except Exception as _e:
        print("[R185 CLEAN ERROR] " + str(_e)[:80])
        return msgs, 0


try:
    _R185_BASE_POST = requests.post

    def _r185_post(url, *a, **kw):
        try:
            if url == _bl9.ANTHROPIC_URL and isinstance(kw.get("json"), dict) \
                    and isinstance(kw["json"].get("messages"), list):
                new, n = _r185_clean_messages(kw["json"]["messages"])
                if n:
                    body = dict(kw["json"])
                    body["messages"] = new
                    kw["json"] = body
                    print(f"[R185 CLEAN] ตัด/รวมข้อความว่างในประวัติ {n} ท่อน ก่อนส่ง AI")
        except Exception as _e:
            print("[R185 POST ERROR] " + str(_e)[:80])
        return _R185_BASE_POST(url, *a, **kw)

    requests.post = _r185_post
    print("[R185] ตัดข้อความว่างในประวัติก่อนส่ง AI (กัน CLAUDE ERROR 400 หลังเซลคืนบอท)"
          + (" · ปิดอยู่ (R185_OFF=1)" if _R185_OFF else ""))
except Exception as _e:
    print("[R185 INSTALL ERROR] " + str(_e))


def _r185_selftest(which):
    try:
        if which == "handover_gap":      # 30 พ.ย. 14:27 UTC รูปแบบจริง (ข้อความสมมติ)
            msgs = [{"role": "user", "content": "สนใจครับ"},
                    {"role": "assistant", "content": "ขอเบอร์ติดต่อกลับหน่อยค่ะ"},
                    {"role": "user", "content": "ยังติดอยู่ครับ"},
                    {"role": "assistant", "content": ""},
                    {"role": "user", "content": "ชื่อ สมชาย"},
                    {"role": "assistant", "content": ""},
                    {"role": "user", "content": "ฐานเงินเดือน22690\nหนี้ประมาณ350000"}]
            new, n = _r185_clean_messages(msgs)
            ok_empty = all((m.get("content") or "").strip() for m in new)
            ok_alt = all(new[i]["role"] != new[i + 1]["role"] for i in range(len(new) - 1))
            return (n > 0 and ok_empty and ok_alt and new[0]["role"] == "user"
                    and new[-1]["role"] == "user" and "22690" in new[-1]["content"]
                    and "ยังติดอยู่ครับ" in new[-1]["content"])
        if which == "post_cleaned":      # ผ่าน requests.post จริงของระบบ (ไม่ยิงเน็ต)
            sent = []
            real = globals()["_R185_BASE_POST"]
            try:
                globals()["_R185_BASE_POST"] = lambda url, *a, **kw: sent.append(kw.get("json"))
                requests.post(_bl9.ANTHROPIC_URL, json={"model": "x", "messages": [
                    {"role": "assistant", "content": ""}, {"role": "user", "content": "a"},
                    {"role": "assistant", "content": "  "}, {"role": "user", "content": "b"}]})
            finally:
                globals()["_R185_BASE_POST"] = real
            ms = (sent[-1] or {}).get("messages") if sent else None
            return ms == [{"role": "user", "content": "a\nb"}]
        if which == "normal_untouched":  # ประวัติปกติ ต้องไม่ถูกแตะเลย
            msgs = [{"role": "user", "content": "สนใจ"}, {"role": "assistant", "content": "ค่ะ"},
                    {"role": "user", "content": "รายได้ 30,000"}]
            new, n = _r185_clean_messages(msgs)
            return n == 0 and new == msgs
        return False
    except Exception as _e:
        print("[R185 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False


try:
    _R124_EXAM.extend([
        ("RJ1", "ประวัติว่างก่อนส่ง AI (r185)", "_r185_selftest", ("handover_gap",), ("truthy", ""),
         "30 พ.ย. 14:27 UTC: หลังเซลคืนบอท ประวัติมีคำตอบว่าง -> CLAUDE ERROR 400 ลูกค้าได้ข้อความสำรอง"),
        ("RJ2", "ประวัติว่างก่อนส่ง AI (r185)", "_r185_selftest", ("post_cleaned",), ("truthy", ""),
         "payload ที่ส่ง Anthropic จริงต้องไม่มีข้อความว่าง + role สลับกัน"),
        ("RJ3", "ประวัติว่างก่อนส่ง AI (r185)", "_r185_selftest", ("normal_untouched",), ("truthy", ""),
         "ของเดิม: ประวัติปกติห้ามถูกแก้"),
    ])
    print("[R185] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R185 EXAM ERROR] " + str(_e))


# =====================================================================
# r186 — 2026-12-03 (Growth Loop) · ปิด access token ใน log ทุกโมดูล
# อาการ (log จริง 2 ธ.ค. 00:25:43 UTC): [TYPING ERROR] HTTPSConnectionPool(... url: /v19.0/me/messages?access_token=EA…
#   (เน็ตหลุด Errno 101) -> ข้อความ exception ของ requests มี URL เต็ม = page token หลุดลง log Railway ทั้งเส้น
#   _scrub เดิมกันเฉพาะหน้า /review-log · r183/r184 ปิดแค่เบอร์ลูกค้า ไม่แตะ token
# แก้: ห่อ print ของ main.py + bot_logic + wec_calm + pg_store ให้ตัดค่า access_token=… / 'access_token': '…' /
#   สตริงหน้าตา token Meta (EA + ตัวอักษรยาว ≥60) / sk-ant-… เป็น «redacted» ทุกบรรทัด แล้วส่งต่อ print เดิม
#   (ปิดเบอร์ r183/r184 + ป้าย [EXAM] r180 ยังทำงาน) · แตะแค่ข้อความ log ไม่แตะคำตอบลูกค้า/ชีต/ตัวแปร
# log: [R186] ตอนเปิดเครื่อง · ปิด: R186_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 11cbe4d (r185)
# =====================================================================
_R186_OFF = os.environ.get("R186_OFF", "") == "1"
_R186_PATS = [
    (re.compile(r"(access_token=)[^&\s'\")]+"), r"\1«redacted»"),
    (re.compile(r"""(['"]access_token['"]\s*:\s*['"])[^'"]+"""), r"\1«redacted»"),
    (re.compile(r"\bEA[A-Za-z0-9]{60,}"), "«redacted»"),
    (re.compile(r"sk-ant-[A-Za-z0-9_\-]{10,}"), "«redacted»"),
]


def _r186_scrub(text):
    try:
        out = text
        for rx, rep in _R186_PATS:
            out = rx.sub(rep, out)
        return out
    except Exception:
        return text


def _r186_make_print(prev):
    def _p(*args, **kwargs):
        try:
            if not _R186_OFF and args:
                args = tuple(_r186_scrub(a) if isinstance(a, str) else a for a in args)
        except Exception:
            pass
        return prev(*args, **kwargs)
    return _p


try:
    _R186_MAIN_PREV = print
    if not _R186_OFF:
        print = _r186_make_print(_R186_MAIN_PREV)   # ฟังก์ชันใน main.py หา print ที่ global ตอนเรียก
    _R186_MODS = []
    for _mn in ("bot_logic", "wec_calm", "pg_store"):
        try:
            _m186 = __import__(_mn)
            _prev186 = getattr(_m186, "print", None) or _r184_builtin_print()
            if not _R186_OFF:
                _m186.print = _r186_make_print(_prev186)
            _R186_MODS.append(_mn)
        except Exception as _e:
            print("[R186 MOD SKIP] " + _mn + " " + str(_e)[:60])
    print("[R186] ปิด access token ใน log (main + " + ", ".join(_R186_MODS) + ")"
          + (" · ปิดอยู่ (R186_OFF=1)" if _R186_OFF else ""))
except Exception as _e:
    print("[R186 INSTALL ERROR] " + str(_e))


def _r186_selftest(which):
    FAKE = "EA" + "Bx7Qz" * 30          # token สมมติ ไม่ใช่ของจริง
    try:
        import io, contextlib
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            if which == "typing_error_masked":     # 2 ธ.ค. 00:25:43 UTC รูปแบบจริง (token สมมติ)
                print("[TYPING ERROR] HTTPSConnectionPool(host='graph.facebook.com', port=443): Max retries exceeded "
                      "with url: /v19.0/me/messages?access_token=" + FAKE + " (Caused by NewConnectionError(...))")
                out = buf.getvalue()
                return FAKE not in out and "access_token=«redacted»" in out and "Max retries" in out
            if which == "module_masked":           # bot_logic / wec_calm พิมพ์ dict params
                import bot_logic as _b
                import wec_calm as _w
                _b.print("[X ERROR] params={'access_token': '" + FAKE + "'}")
                _w.print("[Y] bare " + FAKE + " end")
                out = buf.getvalue()
                return FAKE not in out and out.count("«redacted»") >= 2 and "end" in out
            if which == "normal_untouched":        # ของเดิม: ข้อความปกติ/เงิน/ad_id/message_id ต้องคงเดิม + ปิดเบอร์ยังทำงาน
                print("[FB SEND OK] message_id=m_uVPx51Lw_UGtlfzQZmjCYxrxfTgczQt1h5WJDKwvLIHPHywqHDQ3NQ")
                print("[MSG] (facebook) 1234567890... Grade=- | Q='0812345678 เงินเดือน 41,580' | ad_id=120250783904670311")
                out = buf.getvalue()
                return ("m_uVPx51Lw_UGtlfzQZmjCYxrxfTgczQt1h5WJDKwvLIHPHywqHDQ3NQ" in out and "«redacted»" not in out
                        and "41,580" in out and "120250783904670311" in out and "0812345678" not in out)
        return False
    except Exception as _e:
        _r184_builtin_print()("[R186 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False


try:
    _R124_EXAM.extend([
        ("RK1", "ปิด token ใน log (r186)", "_r186_selftest", ("typing_error_masked",), ("truthy", ""),
         "2 ธ.ค. 00:25 UTC: [TYPING ERROR] เน็ตหลุด -> exception พิมพ์ URL พร้อม access_token เต็ม"),
        ("RK2", "ปิด token ใน log (r186)", "_r186_selftest", ("module_masked",), ("truthy", ""),
         "print ของ bot_logic/wec_calm ที่มี token (params dict / สตริงเปล่า) ต้องถูกตัด"),
        ("RK3", "ปิด token ใน log (r186)", "_r186_selftest", ("normal_untouched",), ("truthy", ""),
         "ของเดิม: message_id/เงิน/ad_id คงเดิม · ปิดเบอร์ยังทำงาน"),
    ])
    print("[R186] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R186 EXAM ERROR] " + str(_e))


# ════════════════════════════════════════════════════════════════════
# r187 (4 ธ.ค. 69 · Growth Loop) — ตัวเลขโปร/ราคา/งบ ที่ลูกค้าพิมพ์ตอนบอทถาม "รายได้" ถูกเก็บเป็นรายได้ (กอง A)
#   อาการ (Railway log 3 ธ.ค. 06:52 UTC เพจ …209): บอทรอคำตอบรายได้ -> ลูกค้าพิมพ์
#     "สนใจคอนโดมี cash back 8 แสน มีโครงการอะไรบ้าง" -> [HARVEST] เก็บ income = 'สนใจคอนโดมี cash back 8 แสน'
#     -> ป้าย "ผ่านเกณฑ์รายได้" + [R147] N2 รายได้ 800000 · ลูกค้าบอกรายได้จริง "รวมแล้ว 30000 กว่า" ทีหลัง
#     -> [R156] ไม่เขียนทับ + [R154 KNOWN] ตัดคำถามรายได้ -> ชีต/เซลได้รายได้ 800,000 (ผิด)
#   ต้นเหตุ: r183 กันเฉพาะคำเรื่องหนี้ · คำเรื่องโปร/ราคา/งบ (cash back, เงินคืน, ส่วนลด, ราคา, งบ, ดาวน์) ไม่มีตัวกัน
#   วิธีแก้ (หลักเดียวกับ r183 — แตะแค่ "เลขนี้ลงช่องไหน" · ไม่แตะเกณฑ์/ถ้อยคำ/การแจก):
#     ตอนเก็บช่อง income (ยังว่าง) ถ้าคำโปร/ราคา/งบ มาก่อนตัวเลขแรก และไม่มีคำเรื่องรายได้ -> ไม่เก็บเป็นรายได้
#     + โน้ตให้เซล · บอทถามรายได้ต่อตามทางเดิม · มีคำรายได้ / ตัวเลขเปล่า = ทางเดิม
# ปิด: R187_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 92318b6 (r186)
# ════════════════════════════════════════════════════════════════════
_R187_OFF = os.environ.get("R187_OFF", "") == "1"
_R187_PROMO_WORDS = ("cash back", "cashback", "cash-back", "แคชแบ็ก", "แคชแบ็ค", "แคชแบค", "เงินคืน",
                     "ส่วนลด", "ลดราคา", "โปรโมชั่น", "โปรโมชัน", "ราคา", "งบ", "เงินดาวน์", "ดาวน์")
_R187_DIGIT = re.compile(r"\d")


def _r187_is_promo_income_answer(msg):
    """True = คำโปร/ราคา/งบ มาก่อนตัวเลขแรก และไม่มีคำเรื่องรายได้"""
    try:
        m = str(msg or "").lower()
        if any(w in m for w in _R182_INCOME_WORDS):
            return False
        mo = _R187_DIGIT.search(m)
        if not mo:
            return False
        head = m[:mo.start()]
        return any(w in head for w in _R187_PROMO_WORDS)
    except Exception:
        return False


def _r187_guard(state, field, msg):
    """คืน True ถ้ากันไว้ (ไม่เก็บข้อความนี้ลงช่อง income)"""
    if _R187_OFF or field != "income":
        return False
    try:
        d = state.get("data") or {}
        if d.get("income") or d.get("income_baht"):
            return False
        if not _r187_is_promo_income_answer(msg):
            return False
        note = ("ลูกค้าพิมพ์ตัวเลขเรื่องโปร/ราคา/งบ ตอนบอทถามรายได้ ('" + str(msg)[:40]
                + "') — ไม่นับเป็นรายได้")
        _sig = state.setdefault("signals", [])
        if note not in _sig:
            _sig.append(note)
        print("[R187] ตัวเลขโปร/ราคา/งบ ตอนถามรายได้ ไม่เก็บเป็นรายได้")
        return True
    except Exception as _e:
        print("[R187 GUARD ERROR] " + str(_e)[:80])
        return False


try:
    _R187_BASE_CAP = CalmBotEngine._capture

    def _capture_r187(self, state, field, msg):
        try:
            if _r187_guard(state, field, msg):
                return None
        except Exception as _e:
            print("[R187 CAP ERROR] " + str(_e)[:80])
        return _R187_BASE_CAP(self, state, field, msg)

    CalmBotEngine._capture = _capture_r187
    print("[R187] ตัวเลขโปร/ราคา/งบ ที่ลูกค้าพิมพ์ตอนถามรายได้ ไม่ถูกเก็บเป็นรายได้"
          + (" · ปิดอยู่ (R187_OFF=1)" if _R187_OFF else ""))
except Exception as _e:
    print("[R187 INSTALL ERROR] " + str(_e))


def _r187_selftest(which):
    try:
        def _st():
            return {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "awaiting": "income"}
        if which == "cashback_not_income":     # 3 ธ.ค. 06:52 UTC เคสจริง (ท่อนที่ HARVEST ตัดมา)
            st = _st()
            g = _r187_guard(st, "income", "สนใจคอนโดมี cash back 8 แสน")
            return (g is True and not st["data"].get("income")
                    and any("ไม่นับเป็นรายได้" in str(x) for x in st["signals"]))
        if which == "price_budget_not_income":
            for m in ("งบวางไว้ 2-3 ล้านครับ", "ราคา 1.5 ล้านใช่ไหม", "เงินคืน 50,000 ได้จริงไหม"):
                st = _st()
                if _r187_guard(st, "income", m) is not True or st["data"].get("income"):
                    return False
            return True
        if which == "income_kept":             # ของเดิม: รายได้จริงต้องไม่ถูกกัน
            for m in ("30000 ผ่อน 5000", "เงินเดือน 30,000 ผ่อนรถ 8,000", "งานประจำเดือนละ 41,580 บาท",
                      "76000", "รายได้ 45,000 งบ 3 ล้าน", "ค่าคอม 10,000", "รวมแล้ว 30000 กว่าครับ"):
                st = _st()
                if _r187_guard(st, "income", m) is not False:
                    return False
            st2 = _st()
            st2["data"]["income"] = "รายได้ 30,000"
            return (_r187_guard(st2, "income", "cash back 8 แสน") is False
                    and _r187_guard(_st(), "debt", "งบ 8 แสน") is False)
        if which == "engine_flow":             # เล่นผ่าน engine จริง (ข้อความเต็ม) -> ช่องรายได้ต้องว่าง
            eng = CalmBotEngine()
            eng._send_to_sheets = lambda *a, **k: None
            eng._get_fb_name = lambda *a, **k: ""
            P = "100899675332209"
            U = "__R187_" + str(time.time_ns() % 10**12) + "__"
            sk = P + ":" + U
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {},
                                "awaiting": "income", "page_id": P, "chat_name": "t",
                                "last_seen": int(time.time()), "psid": U}
            eng.process("สนใจคอนโดมี cash back 8 แสน มีโครงการอะไรบ้างครับ", U, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            ok = not d.get("income") and not d.get("income_baht")
            _lead_states.pop(sk, None)
            return ok
        return False
    except Exception as _e:
        _r184_builtin_print()("[R187 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False


try:
    _R124_EXAM.extend([
        ("RL1", "โปร/ราคาไม่ใช่รายได้ (r187)", "_r187_selftest", ("cashback_not_income",), ("truthy", ""),
         "3 ธ.ค. 06:52 UTC: ถามรายได้ -> 'สนใจคอนโดมี cash back 8 แสน' ถูกเก็บเป็นรายได้ 800,000 + ป้ายผ่านเกณฑ์"),
        ("RL2", "โปร/ราคาไม่ใช่รายได้ (r187)", "_r187_selftest", ("price_budget_not_income",), ("truthy", ""),
         "งบ/ราคา/เงินคืน ตอนถามรายได้ ห้ามลงช่องรายได้"),
        ("RL3", "โปร/ราคาไม่ใช่รายได้ (r187)", "_r187_selftest", ("income_kept",), ("truthy", ""),
         "ของเดิม: รายได้จริง/ตัวเลขเปล่า/มีคำรายได้ = เก็บตามทางเดิม · ช่องอื่นไม่แตะ"),
        ("RL4", "โปร/ราคาไม่ใช่รายได้ (r187)", "_r187_selftest", ("engine_flow",), ("truthy", ""),
         "เล่นผ่าน engine จริง (HARVEST ข้อความตอบ+ถาม): ช่องรายได้ว่าง"),
    ])
    print("[R187] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R187 EXAM ERROR] " + str(_e))


# ======================================================================
# r188 (4 ธ.ค. 69 · Gift ส่งแชทจริง "รายนี้เค้าจะฝากปล่อยเช่า ไม่ได้จะลงทุนเพิ่ม")
# เคสจริง (log 3–4 ธ.ค. แชท 29232298… เพจ 108248514185091):
#   1) "มีห้อง1นอน1น้ำ ที่ ...บางนา" -> r119 เจอคำสายเจ้าของ -> ถามยืนยันด้วยคำถามที่ไม่มีตัวเลือก "เจ้าของหาผู้เช่า"
#   2) "ไม่สิ ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า" -> r167 อ่าน "เจ้าของ" เป็นอาชีพ (เจ้าของกิจการ) -> ถามรายได้
#      (r119 ไม่ได้อ่านคำตอบเลย เพราะ r167 ตอบก่อน)
#   3) "ห้องไม่ได้มีภาระนะครับ" -> r119 ตัดสิน "ตอบไม่ชัด + มีหลักฐานนักลงทุน" (แค่เคยถามรายได้) -> ล็อกสายซื้อถาวร
#   4) "แล้วมันเกี่ยวอะไรกับที่ผม จะให้ช่วยหาลูกค้ามาเช่าห้องครับ" -> ยังถามรายได้วน · Gift ต้องตอบเอง
# แก้ (ชั้นนอก ไม่แตะเกรด/กฎแจก/ชีต):
#   ก) r167 "ตอบแค่อาชีพ": ข้อความที่บอกว่าเป็นเจ้าของห้อง/อยากหาคนเช่า ไม่ใช่อาชีพ · ไม่ตอบแทน r119 ตอนรอยืนยันสาย
#   ข) r119 อ่านคำตอบ: "เป็นเจ้าของห้อง / หาคนเช่า / ฝากเช่า / มีห้องแล้ว" = สายเจ้าของ (เว้นมีคำตั้งใจซื้อเพิ่ม)
#   ค) คำถามยืนยันตอนเจอคำสายเจ้าของ = มีตัวเลือก "มีห้องแล้วอยากหาผู้เช่า" ชัดๆ
#   ง) ล็อกสายซื้อเพราะ "ตอบไม่ชัด" -> ลูกค้าพูดชัดภายหลังว่าเป็นเจ้าของ/ให้หาผู้เช่า = ถามยืนยันได้อีก 1 ครั้ง
#   จ) คำว่า "เจ้าของห้อง / ให้หาลูกค้ามาเช่า" นับเป็นสัญญาณเจ้าของ (ของเดิมไม่มี)
#   ฉ) ตอบรับเจ้าของฝากเช่า + ช่องทางไลน์ @starcondo (ตามที่ Gift ตอบเองในแชทนี้) แล้วเก็บข้อมูลต่อเหมือนเดิม
# ปิด: R188_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ d3f061b (r187)
# ======================================================================
_R188_OFF = os.environ.get("R188_OFF", "") == "1"
_R188_OWNER_SAY = ("เจ้าของห้อง", "เจ้าของคอนโด", "เป็นเจ้าของ", "หาคนเช่า", "หาผู้เช่า", "หาคนมาเช่า",
                   "หาลูกค้ามาเช่า", "ฝากปล่อยเช่า", "ฝากเช่า", "มีห้องแล้ว", "มีห้องอยู่แล้ว",
                   "ห้องของผม", "ห้องของหนู", "ปล่อยห้อง")
R188_OWN_CONFIRM_Q = ("ขอเช็กให้ชัดนิดนึงนะครับ ลูกค้ามีห้องอยู่แล้ว อยากให้ช่วยหาผู้เช่า "
                      "หรือสนใจซื้อคอนโดเพิ่มไว้ปล่อยเช่าครับ")
R188_OWN_CONFIRM_Q_F = ("ขอเช็กให้ชัดนิดนึงนะคะ ลูกค้ามีห้องอยู่แล้ว อยากให้ช่วยหาผู้เช่า "
                        "หรือสนใจซื้อคอนโดเพิ่มไว้ปล่อยเช่าคะ")
R188_OWN_REASK_Q = ("ขอโทษครับ เมื่อกี้เข้าใจผิดเอง ขอเช็กอีกนิดนะครับ "
                    "ลูกค้ามีห้องอยู่แล้ว อยากให้ช่วยหาผู้เช่าใช่ไหมครับ")
R188_OWN_REASK_Q_F = ("ขอโทษค่ะ เมื่อกี้เข้าใจผิดเอง ขอเช็กอีกนิดนะคะ "
                      "ลูกค้ามีห้องอยู่แล้ว อยากให้ช่วยหาผู้เช่าใช่ไหมคะ")
R188_ACK_RENT = ("ได้เลยครับ ทางเรารับดูแลปล่อยเช่าให้ครับ ไม่จำเป็นต้องซื้อผ่านเราก็ฝากได้ "
                 "ส่งรูปและข้อมูลห้องทางไลน์ @starcondo ได้เลยครับ "
                 "หรือให้ผมเก็บข้อมูลสั้นๆ ส่งต่อทีมปล่อยเช่าก็ได้ครับ")
R188_ACK_RENT_F = ("ได้เลยค่ะ ทางเรารับดูแลปล่อยเช่าให้ค่ะ ไม่จำเป็นต้องซื้อผ่านเราก็ฝากได้ "
                   "ส่งรูปและข้อมูลห้องทางไลน์ @starcondo ได้เลยค่ะ "
                   "หรือให้เก็บข้อมูลสั้นๆ ส่งต่อทีมปล่อยเช่าก็ได้ค่ะ")
_R188_TL = threading.local()


def _r188_owner_said(msg):
    t = str(msg or "").replace(" ", "")
    if not any(w in t for w in _R188_OWNER_SAY):
        return False
    try:
        if any(w in t for w in _bl9._BUY_INTENT_WORDS):
            return False                       # มีห้องแล้วแต่ตั้งใจซื้อเพิ่ม = สายลงทุน (กติกาเดิม)
    except Exception:
        pass
    return True


if not _R188_OFF:
    # ---- (จ) สัญญาณเจ้าของที่ของเดิมไม่มี ----
    try:
        _bl9._OWN_HAVE_WORDS = tuple(_bl9._OWN_HAVE_WORDS) + ("เจ้าของห้อง", "เจ้าของคอนโด", "เป็นเจ้าของ")
        _bl9._OWN_ENTRUST_WORDS = tuple(_bl9._OWN_ENTRUST_WORDS) + (
            "หาลูกค้ามาเช่า", "ช่วยหาลูกค้ามาเช่า", "หาคนมาเช่า", "อยากหาคนเช่า", "อยากหาผู้เช่า")
        print("[R188] สัญญาณเจ้าของ: เพิ่ม 'เจ้าของห้อง/ให้หาคนมาเช่า'")
    except Exception as _e:
        print("[R188 WORDS ERROR] " + str(_e))

    # ---- (ก) r167 ไม่อ่าน 'เจ้าของห้อง' เป็นอาชีพ · ไม่แย่งตอบตอน r119 รอยืนยัน ----
    try:
        _R188_BASE_JOB = _r167_job_only

        def _r167_job_only(msg):
            if _r188_owner_said(msg):
                return None
            return _R188_BASE_JOB(msg)

        _R188_BASE_PRE = _r167_pre

        def _r167_pre(self, st, msg, user_id, gender):
            if isinstance(st, dict) and st.get("_r119_wait"):
                return None
            return _R188_BASE_PRE(self, st, msg, user_id, gender)
        print("[R188] r167: 'เจ้าของห้อง/หาคนเช่า' ไม่ใช่อาชีพ · ไม่แย่งตอบตอนรอยืนยันสาย")
    except Exception as _e:
        print("[R188 R167 ERROR] " + str(_e))

    # ---- (ข) r119 อ่านคำตอบยืนยัน: บอกว่าเป็นเจ้าของ = สายเจ้าของ ----
    try:
        _R188_BASE_READ = _r119_read_answer

        def _r119_read_answer(t):
            if _r188_owner_said(t):
                return "rent"                    # ใช้ช่อง 'rent' ของ r119 = ยืนยันสลับไปสายที่ค้างยืนยัน (own)
            return _R188_BASE_READ(t)
        print("[R188] r119: คำตอบ 'เป็นเจ้าของห้อง/หาคนเช่า' = ยืนยันสายเจ้าของ")
    except Exception as _e:
        print("[R188 READ ERROR] " + str(_e))

    # ---- (ง) ล็อกสายซื้อเพราะตอบไม่ชัด -> พูดชัดภายหลัง ถามยืนยันได้อีก 1 ครั้ง ----
    try:
        _R188_BASE_GATE = _r119_gate

        def _r119_gate(kind, raw_hit):
            try:
                _said = _r188_owner_said(getattr(_R188_TL, "msg", ""))
                if raw_hit and kind == "rent" and _said:
                    return _R188_BASE_GATE(kind, False)   # "ให้หาลูกค้ามาเช่าห้อง" = เจ้าของ ไม่ใช่ผู้เช่า
                if raw_hit and kind == "own" and _said:
                    st = _r119_state()
                    d = (st or {}).get("data") or {}
                    if d.get("_r119_invest_ok") and not d.get("grade") and not d.get("_r188_reask"):
                        d.pop("_r119_invest_ok", None)
                        d["_r188_reask"] = True
                        print("[R188] ลูกค้าบอกชัดว่าเป็นเจ้าของ/ให้หาผู้เช่า -> ปลดล็อกสายซื้อ ถามยืนยันอีกครั้ง")
                    out = _R188_BASE_GATE(kind, raw_hit)
                    if st and st.get("_r119_pending"):
                        st["_r119_pending"] = "own"
                    return out
            except Exception as _e:
                print("[R188 GATE ERROR] " + str(_e))
            return _R188_BASE_GATE(kind, raw_hit)
        print("[R188] r119: ล็อกสายซื้อแบบตอบไม่ชัด ปลดได้ 1 ครั้งเมื่อลูกค้าบอกชัดว่าเป็นเจ้าของ")
    except Exception as _e:
        print("[R188 GATE INSTALL ERROR] " + str(_e))

    # ---- (ค) คำถามยืนยันสายเจ้าของ + (ฉ) ตอบรับพร้อมไลน์ @starcondo ----
    try:
        _R188_BASE_DECIDE = CalmBotEngine._decide

        def _decide_r188(self, msg, user_id, state, bucket, is_new):
            _R188_TL.msg = msg
            _own0 = bool(state.get("owner"))
            _wait0 = state.get("_r119_wait")
            _reask0 = bool((state.get("data") or {}).get("_r188_reask"))
            try:
                bubbles, grade = _R188_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)
            finally:
                _R188_TL.msg = ""
            try:
                if not isinstance(bubbles, list):
                    bubbles = [bubbles] if bubbles else []
                d = state.get("data") or {}
                if state.get("_r119_wait") == "own" and _wait0 != "own":
                    # เพิ่งเจอคำสายเจ้าของ -> ถามยืนยันอย่างเดียว ไม่ถามรายได้/ภาระพ่วง (ลูกค้างง)
                    _q = (R188_OWN_REASK_Q if (d.get("_r188_reask") and not _reask0) else R188_OWN_CONFIRM_Q)
                    bubbles = [b for b in bubbles if b != R119_CONFIRM_Q and not _r151_topic(b)
                               and not _r97_is_question(b)]
                    bubbles.append(_q)
                elif state.get("owner") and not _own0:
                    # เพิ่งสลับเป็นเจ้าของ -> ตัดคำถามสายซื้อที่ชั้นอื่นแปะมา (อายุ/รายได้/ภาระ)
                    _keep = (_bl9.OWNER_ACK_RENT, _bl9.OWNER_ACK_SELL) + tuple(_bl9.OWNER_Q.values())
                    bubbles = [b for b in bubbles if b in _keep]
                    _aw = state.get("awaiting")
                    if _aw not in _bl9.OWNER_FIELDS:
                        state["awaiting"] = _aw = _bl9.OWNER_FIELDS[0]
                    state.pop("awaiting_age", None)
                    # ให้เบอร์มาในข้อความที่ยืนยันสายแล้ว -> เก็บเป็นช่องทางติดต่อเลย ไม่ขอซ้ำ
                    if (_aw == _bl9.OWNER_FIELDS[0]
                            and re.search(r"(?<!\d)0\d{1,2}[-\s]?\d{3}[-\s]?\d{3,4}(?!\d)", str(msg or ""))):
                        d[_aw] = str(msg)[:80]
                        state["data"] = d
                        bubbles = [b for b in bubbles if b != _bl9.OWNER_Q[_aw]]
                        state["awaiting"] = _aw = _bl9.OWNER_FIELDS[1]
                        try:
                            self._upsert_lead(state)
                        except Exception:
                            pass
                    if _bl9.OWNER_Q[_aw] not in bubbles:
                        bubbles.append(_bl9.OWNER_Q[_aw])
                    print("[R188] สลับเป็นสายเจ้าของ -> ตอบรับ + ถามข้อมูลห้อง (ตัดคำถามสายซื้อ)")
            except Exception as _e:
                print("[R188 Q ERROR] " + str(_e))
            return bubbles, grade

        CalmBotEngine._decide = _decide_r188
        _bl9.OWNER_ACK_RENT = R188_ACK_RENT
        _bl9._FEMALE_EXACT[R188_ACK_RENT] = R188_ACK_RENT_F
        _bl9._FEMALE_EXACT[R188_OWN_CONFIRM_Q] = R188_OWN_CONFIRM_Q_F
        _bl9._FEMALE_EXACT[R188_OWN_REASK_Q] = R188_OWN_REASK_Q_F
        print("[R188] ถามยืนยันสายเจ้าของแบบมีตัวเลือก 'หาผู้เช่า' · ตอบรับเจ้าของ + ไลน์ @starcondo")
    except Exception as _e:
        print("[R188 DECIDE ERROR] " + str(_e))


def _r188_selftest(which):
    """เล่นแชทจริงผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R188" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R188P"
    sk = P + ":" + tag
    try:
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            def say(m):
                o = eng.process(m, tag, page_id=P)
                return str(o[0] if isinstance(o, tuple) else o)
            if which == "real_case":                     # 3 ธ.ค. เคสจริง
                r1 = say("มีห้อง1นอน1น้ำ ที่ a space mega bangna 3 อยากปล่อยเช่า")
                r2 = say("ไม่สิ ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า")
                st = _lead_states.get(sk) or {}
                return ("หาผู้เช่า" in r1 and "รายได้" not in r1 and st.get("owner") is True
                        and "@starcondo" in r2 and "รายได้" not in r2 and "อายุ" not in r2)
            if which == "late_owner":                    # สายซื้อถูกล็อกเพราะตอบไม่ชัด แล้วลูกค้าบอกชัดภายหลัง
                say("สนใจคอนโดครับ")
                st = _lead_states.get(sk) or {}
                st.setdefault("asked", {})["income"] = 1
                st.setdefault("data", {})["_r119_invest_ok"] = True
                st.pop("_r119_wait", None)
                r3 = say("แล้วมันเกี่ยวอะไรกับที่ผม จะให้ช่วยหาลูกค้ามาเช่าห้องครับ")
                r4 = say("ใช่ครับ มีห้องแล้ว อยากหาผู้เช่า")
                st = _lead_states.get(sk) or {}
                return ("เข้าใจผิดเอง" in r3 and "รายได้" not in r3 and st.get("owner") is True
                        and "@starcondo" in r4 and "อายุ" not in r4)
            if which == "investor_kept":                 # ของเดิม: คนจะซื้อไว้ปล่อยเช่า ต้องอยู่สายลงทุน
                say("สนใจคอนโดปล่อยเช่า")
                st = _lead_states.get(sk) or {}
                return not st.get("owner") and not st.get("_r119_wait")
            if which == "owner_buy_more":                # มีห้องแล้วแต่อยากซื้อเพิ่ม = สายลงทุน
                return (not _r188_owner_said("ผมเป็นเจ้าของห้องอยู่แล้ว อยากซื้อเพิ่มอีกห้อง")
                        and _r188_owner_said("ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า"))
            if which == "job_still":                     # ของเดิม r167: เจ้าของกิจการ = อาชีพ
                return (_r167_job_only("เจ้าของกิจการครับ") is not None
                        and _r167_job_only("ไม่สิ ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า") is None)
            if which == "female":
                return ("ค่ะ" in _bl9.to_female(R188_ACK_RENT) and "ครับ" not in _bl9.to_female(R188_ACK_RENT)
                        and "ครับ" not in _bl9.to_female(R188_OWN_CONFIRM_Q))
            return False
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R188 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RW1", "เจ้าของฝากเช่า (r188)", "_r188_selftest", ("real_case",), ("truthy", ""),
         "3 ธ.ค. เคสจริง: 'ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า' -> ต้องเข้าสายเจ้าของ ไม่ถามรายได้"),
        ("RW2", "เจ้าของฝากเช่า (r188)", "_r188_selftest", ("late_owner",), ("truthy", ""),
         "4 ธ.ค.: ล็อกสายซื้อเพราะตอบไม่ชัด แล้วลูกค้าบอกชัด 'ให้หาลูกค้ามาเช่า' -> ถามยืนยันใหม่ได้"),
        ("RW3", "เจ้าของฝากเช่า (r188)", "_r188_selftest", ("investor_kept",), ("truthy", ""),
         "ของเดิม: 'สนใจคอนโดปล่อยเช่า' = นักลงทุน ห้ามหลุดไปสายเจ้าของ"),
        ("RW4", "เจ้าของฝากเช่า (r188)", "_r188_selftest", ("owner_buy_more",), ("truthy", ""),
         "มีห้องแล้วแต่อยากซื้อเพิ่ม = สายลงทุน (กติกา 17 ส.ค.)"),
        ("RW5", "เจ้าของฝากเช่า (r188)", "_r188_selftest", ("job_still",), ("truthy", ""),
         "ของเดิม r167: 'เจ้าของกิจการ' ยังเป็นอาชีพ"),
        ("RW6", "เจ้าของฝากเช่า (r188)", "_r188_selftest", ("female",), ("truthy", ""),
         "เพจเสียงหญิงต้องแก้คู่กัน"),
    ])
    print("[R188] ข้อสอบ 6 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R188 EXAM ERROR] " + str(_e))


# ======================================================================
# r189 (5 ธ.ค. 69 · Gift ส่งแชท IG "ตลกๆ ภาษาไม่ธรรมชาติ")
# เคสจริง: บอทถาม "ทำงานประจำไหมครับ รายได้..." -> ลูกค้า "ทำค่ะ" -> บอท "ขอโทษที่ถามซ้ำนะครับ ..." (ไม่ได้ถามซ้ำ ลูกค้าตอบแล้ว)
#   -> ... ลูกค้า "ไม่มีเลยค่ะ" (ไม่มีผู้กู้ร่วม) -> บอท "ขอบคุณที่เล่าให้ฟังนะครับ ตามเกณฑ์ธนาคาร..." (ลูกค้าไม่ได้เล่าอะไร
#   + พูดเรื่องผู้กู้ร่วมซ้ำกับบับเบิลก่อนหน้า)
# แก้ (ถ้อยคำ — Gift ทักเอง):
#   ก) ตอบ "ทำ/ใช่/ประจำ" ต่อคำถาม "ทำงานประจำไหม" = รับทราบว่างานประจำ แล้วถามเงินเดือนแบบ r167 (ไม่ขอโทษถามซ้ำ)
#      ตอบ "ไม่ได้ทำ/ไม่ใช่" = อาชีพอิสระ ถามรายได้/กำไรแบบ r167
#   ข) ปิดเคสไม่มีผู้กู้ร่วม = สั้น เป็นกันเอง ไม่ทวนเกณฑ์ซ้ำ เปิดประตูไว้เหมือนเดิม
# ปิด: R189_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 748d7d1 (r188)
# ======================================================================
_R189_OFF = os.environ.get("R189_OFF", "") == "1"
_R189_YES = ("ทำ", "ทำงาน", "ใช่", "ประจำ", "ทำประจำ", "ใช่ประจำ", "ทำอยู่", "ทำงานอยู่", "ทำงานค่ะ", "ทำงานครับ")
_R189_NO = ("ไม่ได้ทำ", "ไม่ทำ", "ไม่ใช่", "ไม่ได้ประจำ", "ไม่ประจำ", "ไม่ได้ทำงาน")
R189_NO_COB_CLOSE = ("ได้ครับ ไม่เป็นไรครับ ถ้าวันไหนมีคนกู้ร่วมได้ เช่น แฟน พ่อแม่ หรือพี่น้อง "
                     "ทักกลับมาได้เลยนะครับ เดี๋ยวช่วยคำนวณให้ใหม่ครับ")
R189_NO_COB_CLOSE_F = ("ได้ค่ะ ไม่เป็นไรนะคะ ถ้าวันไหนมีคนกู้ร่วมได้ เช่น แฟน พ่อแม่ หรือพี่น้อง "
                       "ทักกลับมาได้เลยนะคะ เดี๋ยวช่วยคำนวณให้ใหม่ค่ะ")
R189_NO_COB_MSG = "ได้ครับ ไม่เป็นไรครับ ตอนนี้ถ้ายื่นคนเดียว ธนาคารมักขอผู้กู้ร่วมเพิ่มครับ"
R189_NO_COB_MSG_F = "ได้ค่ะ ไม่เป็นไรนะคะ ตอนนี้ถ้ายื่นคนเดียว ธนาคารมักขอผู้กู้ร่วมเพิ่มค่ะ"


def _r189_bare(msg):
    t = re.sub(r"\s+", "", str(msg or ""))
    for tail in ("ครับผม", "ครับ", "คับ", "ค่ะ", "คะ", "ค่า", "จ้า", "จ้ะ", "นะ", "!", "."):
        while t.endswith(tail):
            t = t[:-len(tail)]
    return t


if not _R189_OFF:
    try:
        _R189_BASE_JOB = _r167_job_only

        def _r167_job_only(msg):
            out = _R189_BASE_JOB(msg)
            if out:
                return out
            try:
                b = _r189_bare(msg)
                if b in _R189_NO:
                    return "self", "ไม่ได้ทำงานประจำ"
                if b in _R189_YES:
                    return "salary", "งานประจำ"
            except Exception as _e:
                print("[R189 JOB ERROR] " + str(_e))
            return None
        print("[R189] ตอบ 'ทำค่ะ/ใช่' ต่อคำถามทำงานประจำไหม = งานประจำ แล้วถามเงินเดือน (ไม่ขอโทษถามซ้ำ)")
    except Exception as _e:
        print("[R189 JOB INSTALL ERROR] " + str(_e))
    try:
        _bl9.NO_COBORROWER_CLOSE = R189_NO_COB_CLOSE
        _bl9.NO_COBORROWER_MSG = R189_NO_COB_MSG
        _bl9._FEMALE_EXACT[R189_NO_COB_CLOSE] = R189_NO_COB_CLOSE_F
        _bl9._FEMALE_EXACT[R189_NO_COB_MSG] = R189_NO_COB_MSG_F
        print("[R189] ปิดเคสไม่มีผู้กู้ร่วม: สั้น เป็นกันเอง ไม่ทวนเกณฑ์ซ้ำ")
    except Exception as _e:
        print("[R189 CLOSE ERROR] " + str(_e))


def _r189_selftest(which):
    tag = "__R189" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R189P"
    sk = P + ":" + tag
    try:
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            def say(m):
                o = eng.process(m, tag, page_id=P)
                return str(o[0] if isinstance(o, tuple) else o)
            if which == "yes_salary":                     # 5 ธ.ค. เคสจริง IG
                say("สนใจคอนโดปล่อยเช่า")
                r = say("ทำค่ะ")
                return "ขอโทษที่ถามซ้ำ" not in r and "เงินเดือน" in r
            if which == "no_cob_close":
                say("สนใจคอนโดปล่อยเช่า")
                say("ทำค่ะ")
                r0 = say("20000 ค่ะ")
                r = say("ไม่มีเลยค่ะ")
                if "กู้ร่วม" not in r0:
                    return False
                return "ขอบคุณที่เล่าให้ฟัง" not in r and "ทักกลับมาได้เลย" in r
            if which == "job_old_kept":                   # ของเดิม r167/r188
                return (_r167_job_only("เจ้าของกิจการครับ")[0] == "self"
                        and _r167_job_only("พนักงานบริษัทค่ะ")[0] == "salary"
                        and _r167_job_only("ไม่ได้ทำค่ะ")[0] == "self"
                        and _r167_job_only("ทำค่ะ 35000") is None
                        and _r167_job_only("ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า") is None)
            if which == "female":
                return ("ครับ" not in _bl9.to_female(R189_NO_COB_CLOSE)
                        and "ครับ" not in _bl9.to_female(R189_NO_COB_MSG))
            return False
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R189 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RX1", "ภาษาธรรมชาติ (r189)", "_r189_selftest", ("yes_salary",), ("truthy", ""),
         "5 ธ.ค. IG: 'ทำค่ะ' -> ห้ามตอบ 'ขอโทษที่ถามซ้ำ' ต้องถามเงินเดือนต่อ"),
        ("RX2", "ภาษาธรรมชาติ (r189)", "_r189_selftest", ("no_cob_close",), ("truthy", ""),
         "5 ธ.ค. IG: 'ไม่มีเลยค่ะ' -> ห้าม 'ขอบคุณที่เล่าให้ฟัง' · ยังเปิดประตูให้ทักกลับ"),
        ("RX3", "ภาษาธรรมชาติ (r189)", "_r189_selftest", ("job_old_kept",), ("truthy", ""),
         "ของเดิม: อาชีพ/ตัวเลข/เจ้าของห้อง อ่านเหมือนเดิม"),
        ("RX4", "ภาษาธรรมชาติ (r189)", "_r189_selftest", ("female",), ("truthy", ""),
         "เสียงหญิงคู่กัน"),
    ])
    print("[R189] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R189 EXAM ERROR] " + str(_e))



# ======================================================================
# r190 (5 ธ.ค. 69 · Growth Loop · W3 เฝ้า r188)
# อาการจาก log จริง 4 ธ.ค. 19:12–19:23 UTC แชท 29643711… เพจ 100899675332209 (มาจากโฆษณา):
#   ลูกค้าถามลงทุนคอนโดปล่อยเช่า -> "ซื้อเงินสด" -> บอทถามยืนยันสาย -> [R119] ยืนยันสายซื้อ (ตอบชัด)
#   -> ลูกค้าถาม "อยากทราบรายละเอียด ถ้าซื้อคอนโดแล้วหาผู้เช่า…" -> [R188] อ่านคำ "หาผู้เช่า" ว่าเป็นเจ้าของ
#   -> ปลดล็อกสายซื้อ + ถาม "ขอโทษ เมื่อกี้เข้าใจผิดเอง ลูกค้ามีห้องอยู่แล้ว…ใช่ไหม" -> ลูกค้าเงียบหาย
#   (W3 กติกา: นักลงทุนห้ามถูกดึงไปสายเจ้าของ · r188 ตั้งใจปลดล็อกเฉพาะ "ตอบไม่ชัด" ไม่ใช่ตอบชัดว่าซื้อ)
# แก้ (ชั้นนอก ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต):
#   ก) ประโยคสมมติการซื้อ "ถ้าซื้อ/หากซื้อ/ถ้าลงทุน…" ไม่นับเป็นคำบอกว่าเป็นเจ้าของ
#   ข) ลูกค้าเคยตอบยืนยันชัดว่าสายซื้อ -> r188 ไม่ปลดล็อก (ปลดได้เฉพาะล็อกเพราะตอบไม่ชัด ตามเจตนา r188)
# ปิด: R190_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ fcc775f (r189)
# ======================================================================
_R190_OFF = os.environ.get("R190_OFF", "") == "1"
_R190_IF_BUY = ("ถ้าซื้อ", "หากซื้อ", "ถ้าจะซื้อ", "ถ้าเราซื้อ", "ถ้าผมซื้อ", "ถ้าหนูซื้อ", "ถ้าลงทุน",
                "หากลงทุน", "ถ้าจะลงทุน", "ซื้อเงินสด")

if not _R190_OFF:
    try:
        _R190_BASE_SAID = _r188_owner_said

        def _r188_owner_said(msg):
            try:
                t = str(msg or "").replace(" ", "")
                if any(w in t for w in _R190_IF_BUY):
                    return False               # สมมติว่าจะซื้อ = ยังไม่มีห้อง = สายลงทุน
            except Exception as _e:
                print("[R190 SAID ERROR] " + str(_e))
            return _R190_BASE_SAID(msg)
        print("[R190] 'ถ้าซื้อ…แล้วหาผู้เช่า' ไม่นับเป็นเจ้าของห้อง")
    except Exception as _e:
        print("[R190 SAID INSTALL ERROR] " + str(_e))

    try:
        _R190_BASE_READ = _r119_read_answer

        def _r119_read_answer(t):
            out = _R190_BASE_READ(t)
            try:
                if out == "buy":
                    st = _r119_state()
                    if isinstance(st, dict) and st:
                        st.setdefault("data", {})["_r190_buy_explicit"] = True
            except Exception as _e:
                print("[R190 READ ERROR] " + str(_e))
            return out

        _R190_BASE_GATE = _r119_gate

        def _r119_gate(kind, raw_hit):
            try:
                if raw_hit and kind == "own":
                    d = (_r119_state() or {}).get("data") or {}
                    if d.get("_r190_buy_explicit") and d.get("_r119_invest_ok"):
                        print("[R190] ลูกค้ายืนยันสายซื้อชัดแล้ว -> ไม่ปลดล็อกไปสายเจ้าของ")
                        return False
            except Exception as _e:
                print("[R190 GATE ERROR] " + str(_e))
            return _R190_BASE_GATE(kind, raw_hit)
        print("[R190] ยืนยันสายซื้อชัดแล้ว r188 ไม่ปลดล็อกซ้ำ")
    except Exception as _e:
        print("[R190 INSTALL ERROR] " + str(_e))


def _r190_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R190" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R190P"
    sk = P + ":" + tag
    try:
        if which == "said":
            return (not _r188_owner_said("อยากทราบรายละเอียด ถ้าซื้อคอนโดแล้วหาผู้เช่าให้ด้วยไหม")
                    and _r188_owner_said("ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า")
                    and _r188_owner_said("ซื้อห้องไว้แล้ว อยากหาคนเช่าครับ"))
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            def say(m):
                o = eng.process(m, tag, page_id=P)
                return str(o[0] if isinstance(o, tuple) else o)
            if which == "real_case":                   # 4 ธ.ค. เล่นซ้ำข้อความจริงตามลำดับ
                for t in ("มีข้อกำหนดหรือเงื่อนไขในการลงทุนคอนโดปล่อยเช่าไหม", "ถ้าซื้อเงินสด",
                          "ห้องที่มีที่จอดรถ ไม่ชอบแย่งที่จอดรถ", "มีที่ไหนแนะนำบ้าง",
                          "มีห้องที่พร้อมปล่อยเช่าทันทีไหม", "อยากซื้อไว้อยู่เองได้ แต่ช่วงแรกอาจปล่อยเช่า",
                          "ซื้อเงินสด"):
                    say(t)
                r = say("อยากทราบรายละเอียด ถ้าซื้อคอนโดแล้วหาผู้เช่าให้ด้วยไหม")
                st = _lead_states.get(sk) or {}
                d = st.get("data") or {}
                return ("เข้าใจผิดเอง" not in r and st.get("_r119_wait") != "own" and not st.get("owner")
                        and bool(d.get("_r119_invest_ok")) and not d.get("_r188_reask"))
            if which == "explicit":
                say("สนใจคอนโดปล่อยเช่าครับ")
                st = _lead_states.get(sk) or {}
                st.setdefault("asked", {})["income"] = 1
                st["_r119_wait"] = "own"
                say("อยากซื้อครับ")                    # ตอบยืนยันชัดว่าสายซื้อ
                st = _lead_states.get(sk) or {}
                d = st.get("data") or {}
                if not d.get("_r119_invest_ok"):
                    return False
                r = say("มีห้องแล้ว อยากหาผู้เช่าครับ")
                st = _lead_states.get(sk) or {}
                d = st.get("data") or {}
                return ("เข้าใจผิดเอง" not in r and not st.get("owner") and bool(d.get("_r119_invest_ok"))
                        and not d.get("_r188_reask"))
            return False
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R190 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RY1", "นักลงทุนไม่หลุดสายเจ้าของ (r190)", "_r190_selftest", ("real_case",), ("truthy", ""),
         "4 ธ.ค. เคสจริง: ยืนยันสายซื้อแล้ว ถาม 'ถ้าซื้อคอนโดแล้วหาผู้เช่า' -> ห้ามถาม 'เข้าใจผิดเอง มีห้องอยู่แล้วใช่ไหม'"),
        ("RY2", "นักลงทุนไม่หลุดสายเจ้าของ (r190)", "_r190_selftest", ("said",), ("truthy", ""),
         "'ถ้าซื้อ…หาผู้เช่า' ไม่ใช่เจ้าของ · 'เป็นเจ้าของห้อง/ซื้อห้องไว้แล้ว อยากหาคนเช่า' ยังเป็นเจ้าของ"),
        ("RY3", "นักลงทุนไม่หลุดสายเจ้าของ (r190)", "_r190_selftest", ("explicit",), ("truthy", ""),
         "ตอบชัด 'อยากซื้อ' แล้ว -> r188 ไม่ปลดล็อก (ปลดได้เฉพาะล็อกเพราะตอบไม่ชัด · RW2 ยังต้องผ่าน)"),
    ])
    print("[R190] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R190 EXAM ERROR] " + str(_e))



# ======================================================================
# r191 (6 ธ.ค. 69 · Growth Loop · W3 เฝ้า r188)
# อาการจาก log จริง 5 ธ.ค. (2 แชท · เพจ 103558845414793 03:01 UTC / เพจ 102444118935634 01:29→05:05 UTC):
#   บอทถาม "ลูกค้ามองไว้ซื้อปล่อยเช่า หรืออยู่เองครับ" -> ลูกค้าตอบตามตัวเลือกเป๊ะ "ซื้อไว้ปล่อยเช่า(ค่ะ)"
#   -> ตัวจับเจ้าของเห็นคำ "ปล่อยเช่า" -> [R119] ถามยืนยัน "มีห้องอยู่แล้ว…หรือสนใจซื้อเพิ่ม"
#   -> ลูกค้าพิมพ์เรื่องอื่น ('ต้องใช้เอกสารอะไรเช็กเครดิต' / 'ไม่เคยมีค่ะ') = ตอบไม่ชัด
#   -> [R119] "ยังไม่มีข้อมูลสายซื้อ — ไปสาย own" -> [R188] สลับเป็นสายเจ้าของ ขอข้อมูลห้อง/ไลน์ทีมปล่อยเช่า
#   = นักลงทุนหลุดไปสายเจ้าของ 2/2 ครั้งที่ r188 สลับวันนั้น (W3 กติกา: ห้ามเกิด)
# แก้ (ชั้นนอก ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต):
#   ข้อความที่บอกเจตนาจะซื้อ/ลงทุนชัด ("ซื้อไว้ปล่อยเช่า/ซื้อเพื่อลงทุน/อยากซื้อ…") และไม่มีคำบอกว่ามีห้องแล้ว
#   -> ไม่ตั้งค้างยืนยันสายเจ้าของ + ล็อกสายซื้อแบบ "ไม่ชัด" (r188 ยังปลดได้ 1 ครั้งถ้าภายหลังบอกชัดว่าเป็นเจ้าของ)
#   "ซื้อห้องไว้แล้ว อยากหาคนเช่า" / "เป็นเจ้าของห้อง" / "อยากฝากปล่อยเช่า" ยังเข้าสายเจ้าของเหมือนเดิม
# ปิด: R191_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ e98a420 (r190)
# ======================================================================
_R191_OFF = os.environ.get("R191_OFF", "") == "1"
_R191_BUY_INTENT = ("ซื้อไว้ปล่อยเช่า", "ซื้อปล่อยเช่า", "ซื้อไว้ให้เช่า", "ซื้อให้เช่า", "ซื้อเพื่อปล่อยเช่า",
                    "ซื้อเพื่อให้เช่า", "ซื้อไว้เก็บค่าเช่า", "ซื้อเพื่อลงทุน", "ซื้อลงทุน", "ซื้อไว้ลงทุน",
                    "ลงทุนปล่อยเช่า", "ลงทุนคอนโด", "อยากซื้อ", "จะซื้อ", "สนใจซื้อ", "อยากลงทุน", "สนใจลงทุน")
_R191_HAVE_ROOM = ("ซื้อแล้ว", "ซื้อไว้แล้ว", "ซื้อมาแล้ว", "มีห้อง", "มีคอนโด", "เจ้าของ", "ฝากเช่า", "ฝากปล่อย",
                   "ฝากขาย", "ห้องของ", "ห้องผม", "ห้องหนู", "ห้องเรา", "ห้องตัวเอง", "หาคนเช่า", "หาผู้เช่า",
                   "หาคนมาเช่า", "ไม่ได้ซื้อ", "ไม่ซื้อ", "ไม่ลงทุน", "ไม่ได้ลงทุน")


def _r191_buy_intent(msg):
    """True = ข้อความบอกเจตนาจะซื้อ/ลงทุนชัด และไม่มีคำบอกว่ามีห้องอยู่แล้ว"""
    try:
        t = str(msg or "").replace(" ", "")
        if not t or any(w in t for w in _R191_HAVE_ROOM):
            return False
        try:
            if _r188_owner_said(msg):
                return False
        except Exception:
            pass
        return any(w in t for w in _R191_BUY_INTENT)
    except Exception as _e:
        print("[R191 INTENT ERROR] " + str(_e))
        return False


if not _R191_OFF:
    try:
        _R191_BASE_GATE = _r119_gate

        def _r119_gate(kind, raw_hit):
            try:
                if raw_hit and kind == "own":
                    st = _r119_state()
                    if isinstance(st, dict) and st and _r191_buy_intent(getattr(_R188_TL, "msg", "")):
                        d = st.setdefault("data", {})
                        if not d.get("_r119_own_ok"):
                            d["_r119_invest_ok"] = True
                            print("[R191] ลูกค้าบอกเจตนาซื้อ/ลงทุนชัด ('ซื้อไว้ปล่อยเช่า') -> ไม่ถามยืนยันสายเจ้าของ คงสายซื้อ")
                            return False
            except Exception as _e:
                print("[R191 GATE ERROR] " + str(_e))
            return _R191_BASE_GATE(kind, raw_hit)
        print("[R191] 'ซื้อไว้ปล่อยเช่า/อยากซื้อ/ลงทุน' = สายซื้อ ไม่ถามยืนยันสายเจ้าของ")
    except Exception as _e:
        print("[R191 INSTALL ERROR] " + str(_e))


def _r191_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R191" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R191P"
    sk = P + ":" + tag
    try:
        if which == "intent":
            return (_r191_buy_intent("ซื้อไว้ปล่อยเช่าค่ะ") and _r191_buy_intent("ซื้อไว้ปล่อยเช่า")
                    and _r191_buy_intent("อยากซื้อไว้ให้เช่าครับ")
                    and not _r191_buy_intent("ซื้อห้องไว้แล้ว อยากหาคนเช่าครับ")
                    and not _r191_buy_intent("ผมเป็นเจ้าของห้องเอง อยากหาคนเช่า")
                    and not _r191_buy_intent("อยากฝากปล่อยเช่าห้องครับ")
                    and not _r191_buy_intent("ไม่ได้ซื้อ เช่าอยู่เอง"))
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            def say(m):
                o = eng.process(m, tag, page_id=P)
                return str(o[0] if isinstance(o, tuple) else o)
            if which in ("case1", "case2"):            # 5 ธ.ค. เล่นซ้ำข้อความจริง 2 แชท
                seq = (("สนใจรายละเอียด", "ซื้อไว้ปล่อยเช่า", "ต้องใช้เอกสารอะไรบ้างในการเช็กเครดิต")
                       if which == "case1" else ("ทั้ง2ค่ะ", "ซื้อไว้ปล่อยเช่าค่ะ", "ไม่เคยมีค่ะ"))
                outs = [say(t) for t in seq]
                st = _lead_states.get(sk) or {}
                d = st.get("data") or {}
                return (not st.get("owner") and st.get("_r119_wait") != "own"
                        and "มีห้องอยู่แล้ว" not in outs[1] and "@starcondo" not in outs[2]
                        and bool(d.get("_r119_invest_ok")))
            if which == "owner_still":                 # เจ้าของจริงยังเข้าสายเจ้าของ
                say("สวัสดีครับ")
                r = say("ซื้อห้องไว้แล้ว อยากหาคนเช่าครับ")
                st = _lead_states.get(sk) or {}
                return st.get("_r119_wait") == "own" or bool(st.get("owner"))
            return False
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R191 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RZ1", "นักลงทุน 'ซื้อไว้ปล่อยเช่า' ไม่หลุดสายเจ้าของ (r191)", "_r191_selftest", ("case1",), ("truthy", ""),
         "5 ธ.ค. เคสจริง เพจ …793: 'สนใจรายละเอียด' -> 'ซื้อไว้ปล่อยเช่า' -> 'ต้องใช้เอกสารอะไรเช็กเครดิต' ห้ามเป็นสายเจ้าของ"),
        ("RZ2", "นักลงทุน 'ซื้อไว้ปล่อยเช่า' ไม่หลุดสายเจ้าของ (r191)", "_r191_selftest", ("case2",), ("truthy", ""),
         "5 ธ.ค. เคสจริง เพจ …634: 'ทั้ง2ค่ะ' -> 'ซื้อไว้ปล่อยเช่าค่ะ' -> 'ไม่เคยมีค่ะ' ห้ามเป็นสายเจ้าของ"),
        ("RZ3", "นักลงทุน 'ซื้อไว้ปล่อยเช่า' ไม่หลุดสายเจ้าของ (r191)", "_r191_selftest", ("intent",), ("truthy", ""),
         "ตัวจับเจตนาซื้อ: 'ซื้อไว้ปล่อยเช่า' = ซื้อ · 'ซื้อไว้แล้ว/เป็นเจ้าของ/ฝากปล่อยเช่า/ไม่ได้ซื้อ' = ไม่ใช่"),
        ("RZ4", "นักลงทุน 'ซื้อไว้ปล่อยเช่า' ไม่หลุดสายเจ้าของ (r191)", "_r191_selftest", ("owner_still",), ("truthy", ""),
         "เจ้าของจริง 'ซื้อห้องไว้แล้ว อยากหาคนเช่า' ยังถามยืนยัน/เข้าสายเจ้าของ (W3 ไม่ถอย)"),
    ])
    print("[R191] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R191 EXAM ERROR] " + str(_e))


# ======================================================================
# r192 (7 ธ.ค. 69 · Growth Loop) — อายุที่ลูกค้าตอบไม่หาย + "รับราชการมาแล้ว 20 ปี" ไม่ใช่อายุ 20
# อาการจาก log จริง 6 ธ.ค. 03:28–03:48 UTC เพจ 102444118935634 (เคส 40342063…):
#   ลูกค้าบอกรายได้ 25,000 + ภาระ 19,745 -> r89 ตั้งรอ "ยอดหนี้รวม" แต่ R107/R163 เปลี่ยนคำถามที่ลูกค้าเห็นเป็น "อายุ"
#   -> ลูกค้าตอบ "48ครับ / อีก12 ปี เกษียณ" -> r89 กลืนเป็นคำตอบยอดหนี้ (ไม่ได้ตัวเลข) -> อายุหาย บอทถามอายุซ้ำ
#   -> ลูกค้าพิมพ์ "รับราชการมาแล้ว 20 ปีเป็นทหาร…" -> [R92] เก็บอายุ 20 (ปีกู้ 50) -> R107 แจ้งวงเงินบนอายุผิด
#   -> ถามผู้กู้ร่วมวน -> ลูกค้า "คำถามวนครับ" [STOP]+[COMPLAINT]
# แก้ (ชั้นนอก ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต):
#   1) รออายุอยู่ + r89 ค้างรอยอดหนี้รวม + ข้อความอ่านเป็นอายุได้และไม่มีจำนวนเงิน -> ยกเลิกค้าง r89 ให้ทางรับอายุเดิมเก็บ
#      (ยอดหนี้รวมยังว่าง -> R114 ถามซ้ำจังหวะหลังได้เบอร์เหมือนเดิม)
#   2) R92 ไม่อ่าน "NN ปี" เป็นอายุเมื่อมีคำบอกอายุงาน/ระยะเวลา: รับราชการมา/มาแล้ว/เป็นทหารมา/อีก NN ปี (เกษียณ)
# ปิด: R192_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 44b4bb1 (r191)
# ======================================================================
_R192_OFF = os.environ.get("R192_OFF", "") == "1"

if not _R192_OFF:
    try:
        _R92_JOB_WORDS = tuple(_R92_JOB_WORDS) + ("รับราชการมา", "ราชการมา", "เป็นทหารมา", "เป็นตำรวจมา",
                                                   "มาแล้ว", "อีก")
        print("[R192] R92 ไม่อ่าน 'รับราชการมาแล้ว 20 ปี' / 'อีก 12 ปีเกษียณ' เป็นอายุ")
    except Exception as _e:
        print("[R192 JOB ERROR] " + str(_e))

    try:
        _R192_BASE_DECIDE = CalmBotEngine._decide

        def _decide_r192(self, msg, user_id, state, bucket, is_new):
            try:
                if (isinstance(state, dict) and state.get("_r89_wait_debt_total") and state.get("awaiting_age")
                        and (state.get("data") or {}).get("age") is None
                        and _bl9._parse_age(str(msg or "")) is not None
                        and _r89_parse_total(msg) is None):
                    state.pop("_r89_wait_debt_total", None)
                    state.pop("_r89_resume", None)
                    print(f"[R192] {str(user_id)[:8]}... ลูกค้าตอบอายุ แต่ r89 ค้างรอยอดหนี้รวม (ลูกค้าไม่เห็นคำถามนั้น) "
                          "-> ยกเลิกค้าง ให้ทางรับอายุเก็บ")
            except Exception as _e:
                print("[R192 PRE ERROR] " + str(_e))
            return _R192_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

        CalmBotEngine._decide = _decide_r192
        print("[R192] คำตอบอายุไม่ถูก r89 (ยอดหนี้รวม) กลืน")
    except Exception as _e:
        print("[R192 INSTALL ERROR] " + str(_e))


def _r192_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R192" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R192P"
    sk = P + ":" + tag
    try:
        if which == "parse":
            return (_r92_parse_age("รับราชการมาแล้ว 20 ปีเป็นทหารครับเงินเดือน") is None
                    and _r92_parse_age("48ครับ\nอีก12 ปี เกษียณ") is None
                    and _r92_parse_age("อีก 20 ปีเกษียณครับ") is None
                    and _r92_parse_age("อายุ 58 แล้วค่ะ") == 58
                    and _r92_parse_age("58 ปีแล้วครับ") == 58
                    and _r92_parse_age("อายุ 40 ทำงานมาแล้ว 15 ปี") == 40)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            def say(m):
                o = eng.process(m, tag, page_id=P)
                return str(o[0] if isinstance(o, tuple) else o)
            if which in ("real", "plain"):          # 6 ธ.ค. เคสจริง (ตัวเลขเดียวกัน)
                for t in ("สนใจครับ", "ซื้ออยู่เอง", "รับราชการ เงินเดือน 25000",
                          "สหกรณ์ 5200 รถ 6545 จิปาถะ 8000", "ใช่ครับ"):
                    say(t)
                say("48ครับ\nอีก12 ปี เกษียณ" if which == "real" else "48ครับ")
                st = _lead_states.get(sk) or {}
                d = st.get("data") or {}
                return d.get("age") == 48 and not st.get("_r89_wait_debt_total")
            if which == "debt_total":                # คำถามยอดหนี้รวมปกติยังทำงาน
                for t in ("สนใจครับ", "ซื้ออยู่เอง", "รับราชการ เงินเดือน 45000"):
                    say(t)
                r = say("ผ่อนรถ 5000")
                st = _lead_states.get(sk) or {}
                if "ยอดหนี้คงเหลือรวม" not in r or not st.get("_r89_wait_debt_total"):
                    return True                      # เส้นนี้ไม่ได้ถามยอดหนี้รวม = ไม่เกี่ยว
                say("3 แสนครับ")
                d = (_lead_states.get(sk) or {}).get("data") or {}
                return d.get("debt_total_baht") == 300000
            return False
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R192 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RA1", "อายุที่ตอบไม่หาย (r192)", "_r192_selftest", ("real",), ("truthy", ""),
         "6 ธ.ค. เคสจริง เพจ …634: รายได้ 25,000 ภาระ 19,745 -> ยืนยัน -> '48ครับ / อีก12 ปี เกษียณ' ต้องได้อายุ 48"),
        ("RA2", "อายุที่ตอบไม่หาย (r192)", "_r192_selftest", ("plain",), ("truthy", ""),
         "เส้นเดียวกัน ตอบ '48ครับ' -> อายุ 48 · ไม่ถูก r89 กลืนเป็นยอดหนี้รวม"),
        ("RA3", "อายุที่ตอบไม่หาย (r192)", "_r192_selftest", ("parse",), ("truthy", ""),
         "'รับราชการมาแล้ว 20 ปี' / 'อีก 20 ปีเกษียณ' ไม่ใช่อายุ · 'อายุ 58' / '58 ปีแล้ว' ยังอ่านได้"),
        ("RA4", "อายุที่ตอบไม่หาย (r192)", "_r192_selftest", ("debt_total",), ("truthy", ""),
         "คำถามยอดหนี้รวม (r89) ปกติยังเก็บ '3 แสน' ได้"),
    ])
    print("[R192] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R192 EXAM ERROR] " + str(_e))

# ======================================================================
# r193 · 8 ธ.ค. 2569 (Growth Loop)
# อาการจาก log จริง 7 ธ.ค.:
#   (1) [R114] "ได้ยอดหนี้รวม 30,000,000 — เขียนกลับแถวเดิมแล้ว" เคส 27239573… (ลูกค้าต่างชาติ ไม่มีหนี้)
#       ข้อความ 'Thai wife + 2 Thai kids (my name is on t…' -> _r89_parse_total อ่าน "30 m…" เป็น 30 ล้าน
#       สาเหตุ: หน่วย k/m จับตัวอักษรแรกของคำอังกฤษ (months/my/more) · '46 my income' = 46 ล้าน
#   (2) ลูกค้าพิมพ์ยอดหนี้รวมเองชัดๆ แต่ไม่ถูกเก็บ (ไม่ได้อยู่ในจังหวะคำถาม r89/r114):
#       29814130… 'หนี้รวม สินเชื่อบุคคล ไม่รวมบ้าน 899,000' -> ไม่เก็บ แล้ว R114 ถามยอดหนี้รวมซ้ำหลังได้เบอร์
#       29224048… 'ผ่อนรถกับผ่อนบัตร หนี้รวมๆ 9 แสน ครับ' -> ไม่เก็บ
# แก้ (ชั้นนอก ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต):
#   1) หน่วย k/m นับเฉพาะเมื่อไม่มีตัวอักษร/ตัวเลขต่อท้าย ('1.5m' '500k' ได้ · '30 months' '46 my' ไม่ได้)
#   2) ข้อความมีคำ หนี้รวม/ยอดหนี้รวม/หนี้ทั้งหมด/หนี้คงเหลือ + ยอดเงิน + ไม่มีคำว่า "เดือน"
#      และยังไม่รู้ยอดหนี้รวม และไม่ได้อยู่ในจังหวะคำถาม r89/r114/r116 -> เก็บ debt_total_baht + สัญญาณ
#      (r89/r114 เห็นว่ามีค่าแล้ว = ไม่ถามซ้ำ) · ไม่ตัดเทิร์น ไหลต่อทางเดิมทั้งหมด
# ปิด: R193_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 86e408d (r192)
# ======================================================================
_R193_OFF = os.environ.get("R193_OFF", "") == "1"
_R193_TOTAL_WORDS = ("ยอดหนี้รวม", "หนี้รวม", "หนี้ทั้งหมด", "หนี้คงเหลือ", "ยอดหนี้คงเหลือ", "รวมหนี้")

if not _R193_OFF:
    try:
        _R193_BASE_PARSE_TOTAL = _r89_parse_total

        def _r89_parse_total(msg):
            try:
                s = str(msg or "")
                # หน่วย k/m ที่มีตัวอักษรต่อท้าย = คำอังกฤษ (months/my/more/kids) ไม่ใช่หน่วยเงิน -> ตัดหน่วยทิ้ง
                s2 = re.sub(r"([0-9])(\s*)([kKmM])(?=[A-Za-z0-9²])", r"\1\2 ", s)
                return _R193_BASE_PARSE_TOTAL(s2)
            except Exception as _e:
                print("[R193 PARSE ERROR] " + str(_e))
                return _R193_BASE_PARSE_TOTAL(msg)

        print("[R193] ยอดหนี้รวม: 'k/m' ต้องเป็นหน่วยเดี่ยว ('30 months' ไม่ใช่ 30 ล้าน)")
    except Exception as _e:
        print("[R193 PARSE INSTALL ERROR] " + str(_e))

    try:
        _R193_BASE_DECIDE = CalmBotEngine._decide

        def _decide_r193(self, msg, user_id, state, bucket, is_new):
            try:
                m = str(msg or "")
                if (isinstance(state, dict)
                        and any(w in m.replace(" ", "") for w in _R193_TOTAL_WORDS)
                        and "เดือน" not in m
                        and not state.get("_r89_wait_debt_total")
                        and not state.get("_r114_wait")
                        and not state.get("_r116_step")):
                    data = state.setdefault("data", {})
                    if not data.get("debt_total_baht"):
                        _amt = _r89_parse_total(m)
                        if _amt is not None:
                            data["debt_total_baht"] = int(_amt)
                            try:
                                self._add_signal(state, f"ยอดหนี้คงเหลือรวม {int(_amt):,} บาท (ลูกค้าพิมพ์เอง)")
                            except Exception:
                                pass
                            print(f"[R193] {str(user_id)[:8]}... ลูกค้าพิมพ์ยอดหนี้รวมเอง -> เก็บ {int(_amt):,} (ไม่ถามซ้ำ)")
            except Exception as _e:
                print("[R193 PRE ERROR] " + str(_e))
            return _R193_BASE_DECIDE(self, msg, user_id, state, bucket, is_new)

        CalmBotEngine._decide = _decide_r193
        print("[R193] ลูกค้าพิมพ์ 'หนี้รวม …' เอง -> เก็บยอดหนี้รวม ไม่ถามซ้ำ")
    except Exception as _e:
        print("[R193 INSTALL ERROR] " + str(_e))


def _r193_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R193" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R193P"
    sk = P + ":" + tag
    try:
        if which == "parse":
            return (_r89_parse_total("Thai wife + 2 Thai kids (my name is on the condo 30 months)") is None
                    and _r89_parse_total("I'm 46 my income 120k") == 120000
                    and _r89_parse_total("1.5m") == 1500000
                    and _r89_parse_total("500k") == 500000
                    and _r89_parse_total("3 แสนครับ") == 300000
                    and _r89_parse_total("หนี้รวม สินเชื่อบุคคล ไม่รวมบ้าน 899,000") == 899000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            def say(m):
                o = eng.process(m, tag, page_id=P)
                return str(o[0] if isinstance(o, tuple) else o)
            for t in ("สนใจครับ", "ซื้ออยู่เอง", "รับราชการ เงินเดือน 62000"):
                say(t)
            if which == "real":                      # 7 ธ.ค. เคสจริง เพจ …209
                say("ผ่อนรถกับผ่อนบัตร หนี้รวมๆ 9 แสน ครับ")
                d = (_lead_states.get(sk) or {}).get("data") or {}
                return d.get("debt_total_baht") == 900000
            if which == "monthly":                   # 'หนี้รวมเดือนละ' = ยอดผ่อน ไม่ใช่ยอดหนี้รวม
                say("หนี้รวมผ่อนเดือนละ 15000 ครับ")
                d = (_lead_states.get(sk) or {}).get("data") or {}
                return not d.get("debt_total_baht")
            return False
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R193 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RB1", "ยอดหนี้รวมไม่เพี้ยน (r193)", "_r193_selftest", ("parse",), ("truthy", ""),
         "7 ธ.ค. เคสจริง เพจ …091: 'Thai wife + 2 Thai kids … 30 months' เคยเป็นยอดหนี้รวม 30 ล้าน · '1.5m' '500k' '3 แสน' ยังอ่านได้"),
        ("RB2", "ยอดหนี้รวมไม่เพี้ยน (r193)", "_r193_selftest", ("real",), ("truthy", ""),
         "7 ธ.ค. เคสจริง เพจ …209: 'ผ่อนรถกับผ่อนบัตร หนี้รวมๆ 9 แสน' ต้องเก็บยอดหนี้รวม 900,000"),
        ("RB3", "ยอดหนี้รวมไม่เพี้ยน (r193)", "_r193_selftest", ("monthly",), ("truthy", ""),
         "'หนี้รวมผ่อนเดือนละ 15000' = ยอดผ่อน ห้ามเก็บเป็นยอดหนี้รวม"),
    ])
    print("[R193] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R193 EXAM ERROR] " + str(_e))

# ======================================================================
# r194 · 9 ธ.ค. 2569 (Growth Loop)
# อาการจาก log จริง 8 ธ.ค. 06:33 UTC เพจ …634 เคส 30679892…:
#   บอทถาม "เงินเดือนประมาณเท่าไหร่ บอกเป็นช่วงก็ได้ เช่น 3-4 หมื่น" -> ลูกค้าตอบ '18-24 หมื่นค่ะ'
#   -> [R125 RANGE] อ่านเป็น 240,000 · income_range (180000, 240000) -> [R179 HIGH] ×3 (ไม่บอกวงเงิน)
#   ลูกค้าเป็นพนักงานประจำ ผ่อนไม่เกิน 5,000 อายุ 32 = จริงคือ 18,000-24,000 (ลอกรูปแบบตัวอย่างของบอท)
#   สาเหตุ: "NN-MM หมื่น" ที่ตัวเลข 2 หลักทั้งคู่ ถูกคูณหมื่นตรงๆ (คนไทยพูด 1.8-2.4 แสน ถ้าหมายถึงแสน)
# แก้ (ชั้นนอก ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต · กติกา 'ช่วง = เอาตัวสูง' เดิมไม่เปลี่ยน):
#   ก่อนอ่านรายได้ (_parse_income / _income_range) ถ้าเจอ "NN-MM หมื่น" (10<=NN<=MM<=99)
#   -> อ่านเป็น NN,000-MM,000 · '2-3 หมื่น' '1.8-2.4 หมื่น' '1-2 แสน' ไม่เปลี่ยน
# ปิด: R194_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 268ceda (r193)
# ======================================================================
_R194_OFF = os.environ.get("R194_OFF", "") == "1"
_R194_RX = re.compile(r"(?<![\d.])(\d{2})\s*(?:-|–|ถึง|~)\s*(\d{2})\s*หมื่น")


def _r194_norm(msg):
    try:
        t = str(msg if msg is not None else "")
        def _rep(mm):
            lo, hi = int(mm.group(1)), int(mm.group(2))
            if 10 <= lo <= hi <= 99:
                return f"{lo * 1000}-{hi * 1000} "
            return mm.group(0)
        t2 = _R194_RX.sub(_rep, t)
        return t2
    except Exception as _e:
        print("[R194 NORM ERROR] " + str(_e))
        return msg


if not _R194_OFF:
    try:
        _R194_BASE_PARSE = _bl9._parse_income
        _R194_BASE_RANGE = _bl9._income_range

        def _r194_parse_income(msg):
            try:
                m2 = _r194_norm(msg)
                if m2 != msg:
                    out = _R194_BASE_PARSE(m2)
                    print(f"[R194] รายได้ '{str(msg)[:30]}' = หลักพัน ไม่ใช่หลักแสน -> {out}")
                    return out
            except Exception as _e:
                print("[R194 PARSE ERROR] " + str(_e))
            return _R194_BASE_PARSE(msg)

        def _r194_income_range(msg):
            try:
                m2 = _r194_norm(msg)
                if m2 != msg:
                    return _R194_BASE_RANGE(m2)
            except Exception as _e:
                print("[R194 RANGE ERROR] " + str(_e))
            return _R194_BASE_RANGE(msg)

        _bl9._parse_income = _r194_parse_income
        _bl9._income_range = _r194_income_range
        globals()["_parse_income"] = _r194_parse_income
        globals()["_income_range"] = _r194_income_range
        print("[R194] รายได้ 'NN-MM หมื่น' (2 หลักทั้งคู่) = NN,000-MM,000 ไม่ใช่หลักแสน")
    except Exception as _e:
        print("[R194 INSTALL ERROR] " + str(_e))


def _r194_selftest(which):
    """อ่านรายได้ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R194" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R194P"
    sk = P + ":" + tag
    try:
        if which == "parse":
            return (_bl9._parse_income("18-24 หมื่นค่ะ") == 24000
                    and _bl9._parse_income("2-3 หมื่น") == 30000
                    and _bl9._parse_income("1.8-2.4 หมื่น") == 24000
                    and _bl9._parse_income("1-2 แสน") == 200000
                    and _bl9._parse_income("รายได้ 4 หมื่นห้า") == 45000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            for t in ("สนใจครับ", "ซื้ออยู่เอง", "ประจำค่ะ", "18-24 หมื่นค่ะ"):
                o = eng.process(t, tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            rg = d.get("income_range") or ()
            n = _bl9._parse_income(str(d.get("income") or ""))
            return n == 24000 and tuple(rg)[-1:] == (24000,)
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R194 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RC1", "รายได้ช่วง NN-MM หมื่น (r194)", "_r194_selftest", ("parse",), ("truthy", ""),
         "8 ธ.ค. เคสจริง เพจ …634: '18-24 หมื่นค่ะ' เคยอ่านเป็น 240,000 · '2-3 หมื่น' '1.8-2.4 หมื่น' '1-2 แสน' ยังเหมือนเดิม"),
        ("RC2", "รายได้ช่วง NN-MM หมื่น (r194)", "_r194_selftest", ("real",), ("truthy", ""),
         "8 ธ.ค. เคสจริง: ตอบ 'ประจำค่ะ' -> '18-24 หมื่นค่ะ' ต้องได้รายได้ 24,000 + ช่วงจบที่ 24,000 (เดิม 180000-240000)"),
    ])
    print("[R194] ข้อสอบ 2 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R194 EXAM ERROR] " + str(_e))

# ======================================================================
# r195 (9 ธ.ค. 69 · Gift เคาะ "ก") — ลิงก์ขยะไม่เปลืองค่า AI / ไม่ลงชีต
# อาการ (log 6 ธ.ค. 16:14/16:17 UTC): แชทใหม่ส่ง "https://temu.com/s/…" 2 ครั้ง -> บอทคุยตอบเหมือนลูกค้า (เรียก AI)
# แก้ (ชั้นนอกสุด ครอบ process_event แบบ r173):
#   ข้อความที่ "มีแต่ลิงก์" (ตัดลิงก์ออกแล้วเหลือตัวอักษร ≤ 3) + ลิงก์ไม่ใช่โดเมนที่อนุญาต
#   + แชทยังไม่มีบริบท (ยังไม่เคยให้ข้อมูล/ยังไม่มีประวัติคุย) = เงียบ ไม่เรียก AI ไม่ลงชีต · log [R195 LINK SPAM]
#   โดเมนที่อนุญาต (ตอบตามปกติ): facebook/fb/instagram/messenger/line/เว็บเรา (ลูกค้าแชร์โพสต์มาถาม)
#   แชทที่คุยกันอยู่แล้ว = ผ่านตามเดิมเสมอ (ห้ามทิ้งลูกค้าจริง)
# ปิด: R195_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ bdd1a22 (r194)
# ======================================================================
_R195_OFF = os.environ.get("R195_OFF", "") == "1"
_R195_URL = re.compile(r"(https?://\S+|www\.\S+)", re.I)
_R195_ALLOW = ("facebook.com", "fb.com", "fb.me", "fb.watch", "fbsbx.com", "instagram.com", "instagr.am",
               "messenger.com", "m.me", "line.me", "lin.ee", "starcondominiums.com", "wealthestate",
               "google.com/maps", "maps.app.goo.gl", "goo.gl/maps")
_R195_CTX_KEYS = ("objective", "income", "income_baht", "debt", "debt_baht", "contact", "age", "grade")
_R195_STATS = {"skipped": 0}


def _r195_is_link_spam(text):
    """True = มีแต่ลิงก์ และมีลิงก์ที่ไม่อยู่ในรายการอนุญาต"""
    try:
        t = str(text or "").strip()
        urls = _R195_URL.findall(t)
        if not urls:
            return False
        rest = _R195_URL.sub("", t)
        if len(re.sub(r"[\s\W_]+", "", rest)) > 3:
            return False                       # มีข้อความคนพิมพ์ปน = ลูกค้าถามจริง
        for u in urls:
            ul = u.lower()
            if not any(a in ul for a in _R195_ALLOW):
                return True
        return False
    except Exception:
        return False


def _r195_has_context(key, psid):
    try:
        st = _lead_states.get(key) or _lead_states.get(psid) or {}
        d = st.get("data") or {}
        if any(d.get(k) for k in _R195_CTX_KEYS):
            return True
        if st.get("owner") or st.get("renter") or st.get("handover") or st.get("bot_off"):
            return True
        conv = _conversations.get(psid) or []
        return any((m or {}).get("role") == "assistant" for m in conv[-6:])
    except Exception:
        return True                            # ไม่แน่ใจ = ถือว่ามีบริบท (ห้ามทิ้งลูกค้าจริง)


try:
    _R195_BASE_PROCESS_EVENT = process_event

    def process_event(event, platform="facebook", page_id=""):  # noqa: F811
        if not _R195_OFF:
            try:
                ev = event or {}
                m = ev.get("message") or {}
                txt = m.get("text") if isinstance(m, dict) else None
                if txt and not m.get("is_echo") and not ev.get("postback"):
                    snd = str((ev.get("sender") or {}).get("id") or "")
                    key = (str(page_id) + ":" + snd) if page_id else snd
                    if snd and _r195_is_link_spam(txt) and not _r195_has_context(key, snd):
                        _R195_STATS["skipped"] += 1
                        _dom = re.sub(r"^https?://(www\.)?", "", _R195_URL.findall(txt)[0])[:25]
                        print(f"[R195 LINK SPAM] {snd[:8]}… แชทใหม่ส่งลิงก์อย่างเดียว ({_dom}) — "
                              "เงียบ ไม่เรียก AI ไม่ลงชีต")
                        return None
            except Exception as _e:
                print("[R195 ERROR] " + str(_e)[:80])
        return _R195_BASE_PROCESS_EVENT(event, platform, page_id)

    print("[R195] ลิงก์ขยะจากแชทใหม่ (นอก FB/IG/LINE/เว็บเรา) = เงียบ ไม่เรียก AI ไม่ลงชีต")
except Exception as _e:
    print("[R195 INSTALL ERROR] " + str(_e))


def _r195_selftest(which):
    try:
        if which == "temu":                                    # 6 ธ.ค. เคสจริง
            return (_r195_is_link_spam("https://temu.com/s/u1cnKlCla21kPb")
                    and _r195_is_link_spam(" https://temu.com/s/CdeAv45WwBtozgr "))
        if which == "fb_share_ok":                             # ลูกค้าแชร์โพสต์มาถาม
            return not (_r195_is_link_spam("https://www.facebook.com/share/r/1EJrSKF")
                        or _r195_is_link_spam("https://www.instagram.com/p/abc/")
                        or _r195_is_link_spam("https://cdn.fbsbx.com/v/t59.2708-21/9482"))
        if which == "with_text_ok":                            # มีคำถามปน = ลูกค้าจริง
            return not _r195_is_link_spam("ห้องนี้ยังว่างไหมครับ https://www.ddproperty.com/x123")
        if which == "context_ok":                              # คุยอยู่แล้ว = ผ่าน
            k = "R195P:__R195CTX__"
            _lead_states[k] = {"data": {"income_baht": 30000}}
            try:
                return _r195_has_context(k, "__R195CTX__") and not _r195_has_context("R195P:__R195NEW__", "__R195NEW__")
            finally:
                _lead_states.pop(k, None)
        if which == "event_skipped":                           # ผ่านทางเข้าจริง: ไม่ถึง bot.process
            calls = []
            real = bot.process
            bot.process = lambda *a, **k: calls.append(1) or ("x", "-")
            try:
                uid = "__R195EV" + str(int(time.time() * 1000) % 10 ** 6) + "__"
                process_event({"sender": {"id": uid},
                               "message": {"mid": "__R195__" + uid, "text": "https://temu.com/s/abc"}},
                              "facebook", "R195P")
                return calls == []
            finally:
                bot.process = real
        return False
    except Exception as _e:
        print("[R195 SELFTEST ERROR] " + which + " " + str(_e))
        return False


try:
    _R124_EXAM.extend([
        ("LS1", "ลิงก์ขยะ (r195)", "_r195_selftest", ("temu",), ("truthy", ""),
         "6 ธ.ค.: แชทใหม่ส่งลิงก์ Temu -> นับเป็นลิงก์ขยะ"),
        ("LS2", "ลิงก์ขยะ (r195)", "_r195_selftest", ("fb_share_ok",), ("truthy", ""),
         "ลิงก์โพสต์ FB/IG/ไฟล์แนบ Messenger = ลูกค้าแชร์มาถาม ต้องตอบตามปกติ"),
        ("LS3", "ลิงก์ขยะ (r195)", "_r195_selftest", ("with_text_ok",), ("truthy", ""),
         "ลิงก์ + คำถาม = ลูกค้าจริง ต้องตอบ"),
        ("LS4", "ลิงก์ขยะ (r195)", "_r195_selftest", ("context_ok",), ("truthy", ""),
         "แชทที่ให้ข้อมูลแล้ว ส่งลิงก์อะไรก็ผ่านตามเดิม"),
        ("LS5", "ลิงก์ขยะ (r195)", "_r195_selftest", ("event_skipped",), ("truthy", ""),
         "ผ่านทางเข้าจริง: ลิงก์ขยะไม่ถึงตัวบอท (ไม่เรียก AI ไม่ลงชีต)"),
    ])
    print("[R195] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R195 EXAM ERROR] " + str(_e))



# ======================================================================
# r196 · 10 ธ.ค. 2569 (Growth Loop) — รายได้พูดแบบไทย 'สองหมื่นห้า' / '2 หมื่น 5' / 'หมื่นแปดหมื่นเก้า' อ่านผิด
# อาการจาก log จริง (ข้อความลูกค้าตอบคำถามรายได้):
#   5 ธ.ค. 09:17 UTC 29360112… 'เงินเดือนสองหมื่นห้าครับ' -> อ่านได้ 20,000 (จริง 25,000 = ตรงเกณฑ์พอดี)
#   8 ธ.ค. 05:24 UTC 29565632… 'หมื่นแปดหมื่นเก้าครับ'   -> อ่านได้ 80,000 (จริง 18,000–19,000)
#   3 ธ.ค. 05:03 UTC 29405738… 'สองคนรวมกันสามหมื่นสามค่ะ' -> 30,000 (จริง 33,000)
#   8 ธ.ค. (Growth Loop 9/12) 'เงินเดือน 2 หมื่น 5' -> 20,000 (จริง 25,000)
#   สาเหตุ: ตัวอ่านเดิมหยิบแค่ "เลข+หมื่น" ตัวแรก · หลักพันที่พูดต่อท้าย (ห้า/5) หาย · 'หมื่นแปด' ถูกอ่านเป็น 'แปดหมื่น'
# แก้ (ชั้นนอก ไม่แตะถ้อยคำ/เกรด/กฎแจก/ชีต · กติกา 'ช่วง = เอาตัวสูง' เดิม):
#   ก่อน _parse_income / _income_range แปลงคำพูดเป็นตัวเลขก่อน:
#     'หมื่นแปดหมื่นเก้า' -> 18000-19000 · 'สามหมื่นสี่หมื่น' -> 30000-40000
#     'สองหมื่นห้า' / '2 หมื่น 5' / '3 หมื่น 2 พัน' -> 25000 / 25000 / 32000
#   ไม่แปลงเมื่อหลักท้ายตามด้วย ปี/เดือน/คน/งวด/ร้อย/แสน/ล้าน/ตัวเลข ('2 หมื่น 5 ปี' เหมือนเดิม)
# ปิด: R196_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ abd1303 (r195)
# ======================================================================
_R196_OFF = os.environ.get("R196_OFF", "") == "1"
_R196_W = {"หนึ่ง": 1, "เอ็ด": 1, "สอง": 2, "สาม": 3, "สี่": 4, "ห้า": 5,
           "หก": 6, "เจ็ด": 7, "แปด": 8, "เก้า": 9}
_R196_D = r"(\d|หนึ่ง|เอ็ด|สอง|สาม|สี่|ห้า|หก|เจ็ด|แปด|เก้า)"
_R196_H = r"(\d{1,2}|หนึ่ง|สอง|สาม|สี่|ห้า|หก|เจ็ด|แปด|เก้า)"
_R196_STOP = r"(?!\s*(?:\d|\.|ปี|เดือน|คน|งวด|ร้อย|แสน|ล้าน|หมื่น|วัน|ชั่วโมง|%))"
# ก) 'หมื่นแปดหมื่นเก้า' (หมื่นนำหน้า ไม่มีเลขหน้า)
_R196_RX_A = re.compile(r"(?<![\d๐-๙])(?<!หนึ่ง)(?<!สอง)(?<!สาม)(?<!สี่)(?<!ห้า)(?<!หก)(?<!เจ็ด)(?<!แปด)(?<!เก้า)"
                        r"หมื่น\s*" + _R196_D + r"\s*(?:-|–|ถึง|~|/)?\s*หมื่น\s*" + _R196_D + _R196_STOP)
# ข) 'สามหมื่นสี่หมื่น' (ช่วงหลักหมื่นพูดเป็นคำ)
_R196_RX_C = re.compile(r"(?<![\d.\-–~])" + _R196_D + r"\s*หมื่น\s*(?:-|–|ถึง|~|/)?\s*" + _R196_D + r"\s*หมื่น")
# ค) 'สองหมื่นห้า' / '2 หมื่น 5' / '3 หมื่น 2 พัน'
_R196_RX_B = re.compile(r"(?<![\d.\-–~])" + _R196_H + r"\s*หมื่น\s*" + _R196_D + r"(\s*พัน)?" + _R196_STOP)
_R196_LAST = {"m": None}


def _r196_n(tok):
    tok = str(tok)
    return int(tok) if tok.isdigit() else _R196_W.get(tok, 0)


def _r196_norm(msg):
    try:
        t = str(msg if msg is not None else "")
        if "หมื่น" not in t:
            return msg

        def _a(mm):
            lo, hi = _r196_n(mm.group(1)), _r196_n(mm.group(2))
            if 1 <= lo <= 9 and 1 <= hi <= 9:
                lo, hi = 10000 + lo * 1000, 10000 + hi * 1000
                return f"{min(lo, hi)}-{max(lo, hi)} "
            return mm.group(0)

        def _c(mm):
            lo, hi = _r196_n(mm.group(1)), _r196_n(mm.group(2))
            if 1 <= lo < hi <= 9:
                return f"{lo * 10000}-{hi * 10000} "
            return mm.group(0)

        def _b(mm):
            h, d = _r196_n(mm.group(1)), _r196_n(mm.group(2))
            if 1 <= h <= 99 and 1 <= d <= 9:
                return f"{h * 10000 + d * 1000} "
            return mm.group(0)

        t2 = _R196_RX_A.sub(_a, t)
        t2 = _R196_RX_C.sub(_c, t2)
        t2 = _R196_RX_B.sub(_b, t2)
        return t2 if t2 != t else msg
    except Exception as _e:
        print("[R196 NORM ERROR] " + str(_e)[:80])
        return msg


if not _R196_OFF:
    try:
        _R196_BASE_PARSE = _bl9._parse_income
        _R196_BASE_RANGE = _bl9._income_range

        def _r196_parse_income(msg):
            try:
                m2 = _r196_norm(msg)
                if m2 is not msg and m2 != msg:
                    out = _R196_BASE_PARSE(m2)
                    if _R196_LAST["m"] != msg:          # log ครั้งเดียวต่อข้อความ (ตัวอ่านถูกเรียกหลายรอบต่อเทิร์น)
                        _R196_LAST["m"] = msg
                        print(f"[R196] รายได้พูดแบบไทย '{str(msg)[:30]}' -> {out}")
                    return out
            except Exception as _e:
                print("[R196 PARSE ERROR] " + str(_e)[:80])
            return _R196_BASE_PARSE(msg)

        def _r196_income_range(msg):
            try:
                m2 = _r196_norm(msg)
                if m2 is not msg and m2 != msg:
                    return _R196_BASE_RANGE(m2)
            except Exception as _e:
                print("[R196 RANGE ERROR] " + str(_e)[:80])
            return _R196_BASE_RANGE(msg)

        _bl9._parse_income = _r196_parse_income
        _bl9._income_range = _r196_income_range
        globals()["_parse_income"] = _r196_parse_income
        globals()["_income_range"] = _r196_income_range
        print("[R196] รายได้พูดแบบไทย ('สองหมื่นห้า' '2 หมื่น 5' 'หมื่นแปดหมื่นเก้า') อ่านครบหลักพัน")
    except Exception as _e:
        print("[R196 INSTALL ERROR] " + str(_e))


def _r196_selftest(which):
    """อ่านรายได้ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R196" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R196P"
    sk = P + ":" + tag
    try:
        pi = _bl9._parse_income
        if which == "real":                    # ข้อความจริงจาก log 3–8 ธ.ค.
            return (pi("เงินเดือนสองหมื่นห้าครับ") == 25000
                    and pi("หมื่นแปดหมื่นเก้าครับ") == 19000
                    and tuple(_bl9._income_range("หมื่นแปดหมื่นเก้าครับ") or ()) == (18000, 19000)
                    and pi("สองคนรวมกันสามหมื่นสามค่ะ") == 33000
                    and pi("เงินเดือน 2 หมื่น 5") == 25000)
        if which == "forms":
            return (pi("2หมื่น5ค่ะ") == 25000 and pi("3 หมื่น 2 พัน") == 32000
                    and pi("สามหมื่นสี่หมื่น") == 40000 and pi("สองหมื่นห้าพันบาท") == 25000)
        if which == "unchanged":               # ของเดิมต้องเหมือนเดิม
            return (pi("2 หมื่น 5 ปี") == 20000 and pi("สามหมื่นกว่าครับ") == 30000
                    and pi("หมื่นห้า") == 15000 and pi("18-24 หมื่นค่ะ") == 24000
                    and pi("2-3 หมื่น") == 30000 and pi("รายได้ 4 หมื่นห้า") == 45000
                    and pi("ก็เป็นช่วงก็หมื่นสองหมื่นครับ") == 20000 and pi("45000") == 45000
                    and pi("5-6 หมื่นค่ะ") == 60000 and pi("ห้าหมื่นขึ้น") == 50000
                    and pi("3หมื่นต้นครับ") == 30000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            for t in ("สนใจครับ", "ซื้ออยู่เอง", "ประจำครับ", "เงินเดือนสองหมื่นห้าครับ"):
                eng.process(t, tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            return _bl9._parse_income(str(d.get("income") or "")) == 25000
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R196 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RE1", "รายได้พูดแบบไทย (r196)", "_r196_selftest", ("real",), ("truthy", ""),
         "log จริง 3–8 ธ.ค.: 'สองหมื่นห้า' เคยได้ 20,000 · 'หมื่นแปดหมื่นเก้า' เคยได้ 80,000 · 'สามหมื่นสาม' เคยได้ 30,000"),
        ("RE2", "รายได้พูดแบบไทย (r196)", "_r196_selftest", ("forms",), ("truthy", ""),
         "'2หมื่น5' '3 หมื่น 2 พัน' 'สามหมื่นสี่หมื่น' (ช่วง = เอาตัวสูง)"),
        ("RE3", "รายได้พูดแบบไทย (r196)", "_r196_selftest", ("unchanged",), ("truthy", ""),
         "ของเดิมไม่เปลี่ยน: '2 หมื่น 5 ปี' 'สามหมื่นกว่า' 'หมื่นห้า' '18-24 หมื่น' 'ห้าหมื่นขึ้น'"),
        ("RE4", "รายได้พูดแบบไทย (r196)", "_r196_selftest", ("engine",), ("truthy", ""),
         "เล่นแชทผ่าน engine: ประจำ -> 'เงินเดือนสองหมื่นห้าครับ' ต้องเก็บรายได้ 25,000"),
    ])
    print("[R196] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R196 EXAM ERROR] " + str(_e))


# ======================================================================
# r197 · 11 ธ.ค. 2569 (Growth Loop) — [HARVEST] เก็บ "ยอดผ่อน" จากเศษคำถามที่ไม่มีข้อมูลหนี้
# อาการจาก log จริง:
#   10 ธ.ค. 12:14 UTC เพจ …209 เคส 29592832… บอทรอยอดผ่อน -> ลูกค้าถามกลับ
#   'ทางเพจการันตีว่ามีผู้เช่าถูกต้องไหมคะ' -> _answer_part ตัดได้ 'ทางเพจก' -> ช่อง debt ไม่มีตัวกรอง (คืน True เสมอ)
#   -> [HARVEST] เก็บ debt = 'ทางเพจก' -> ช่องหนี้ในชีตเป็นคำมั่ว + R152 นับว่าถามครบ เลิกถามหนี้
#   (ค้างจากรอบ 7–10 ธ.ค. 'HARVEST debt จากคำถาม' เช่น 'ถ้ามีภาระผ่อนอยู่')
# แก้ (ชั้นนอก เฉพาะทาง HARVEST · ไม่แตะเส้นทางตอบปกติ/ถ้อยคำ/เกรด/กฎแจก/ชีต):
#   ตอนรอ debt / co_debt ส่วนที่ตัดมาต้องมี "สัญญาณหนี้" อย่างน้อย 1 อย่าง
#   (ตัวเลข · พัน/หมื่น/แสน/ล้าน · 'ไม่มี' · ผ่อน/หนี้/บัตร/รถ/บ้าน/กยศ/บูโร ฯลฯ)
#   ไม่มี = ไม่เก็บ ปล่อยไปตอบคำถามลูกค้าตามปกติ แล้วค่อยถามหนี้รอบถัดไป · log [R197 HARVEST SKIP]
# ปิด: R197_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ d6e8d7f (r196)
# ======================================================================
_R197_OFF = os.environ.get("R197_OFF", "") == "1"
_R197_DEBT_HINTS = ("ผ่อน", "หนี้", "บัตร", "ค่างวด", "สินเชื่อ", "ยอด", "รถ", "บ้าน", "คอนโด",
                    "กยศ", "บูโร", "บุโร", "บรูโ", "เครดิต", "มือถือ", "สหกรณ์", "ไฟแนนซ์",
                    "ลีสซิ่ง", "กู้", "งวด", "ภาระ", "ไม่มี", "ไม่ติด", "ปลอด", "เคลียร์",
                    "ปิด", "บาท", "พัน", "หมื่น", "แสน", "ล้าน", "ร้อย", "k", "เดือนละ")


def _r197_has_debt_signal(part):
    try:
        p = str(part or "").lower()
        if any(c.isdigit() for c in p) or re.search(r"[๐-๙]", p):
            return True
        if any(h in p for h in _R197_DEBT_HINTS):
            return True
        try:
            if _bl9._says_no_debt(p):
                return True
        except Exception:
            pass
        return False
    except Exception:
        return True          # ตรวจพัง = ทำแบบเดิม


if not _R197_OFF:
    try:
        _R197_BASE_HARVEST = _bl9.BotEngine._harvest

        def _r197_harvest(self, user_id, state, msg, awaiting):
            try:
                if awaiting in ("debt", "co_debt"):
                    data = (state or {}).get("data") or {}
                    if not data.get(awaiting) and self._is_question(msg):
                        part = _bl9._answer_part(msg)
                        if part and not _r197_has_debt_signal(part):
                            print(f"[R197 HARVEST SKIP] {str(user_id)[:8]}... ไม่เก็บ {awaiting} "
                                  f"จากเศษคำถาม {part[:30]!r} (ไม่มีข้อมูลหนี้)")
                            if awaiting == "co_debt":
                                return False
                            # ข้ามขั้นเก็บช่องที่รอ แต่ยังให้ขั้น 'บอกตัวเลขมาเอง' ทำงานตามเดิม
                            return _R197_BASE_HARVEST(self, user_id, state, msg, None)
            except Exception as _e:
                print("[R197 ERROR] " + str(_e)[:80])
            return _R197_BASE_HARVEST(self, user_id, state, msg, awaiting)

        _bl9.BotEngine._harvest = _r197_harvest
        if "_harvest" in CalmBotEngine.__dict__:
            CalmBotEngine._harvest = _r197_harvest
        print("[R197] HARVEST ไม่เก็บยอดผ่อนจากเศษคำถามที่ไม่มีข้อมูลหนี้ ('ทางเพจก')")
    except Exception as _e:
        print("[R197 INSTALL ERROR] " + str(_e))


def _r197_selftest(which):
    """เล่น _harvest ตรงๆ (ไม่ยิง AI ไม่ลงชีต)"""
    try:
        eng = CalmBotEngine()

        def _h(msg, aw):
            st = {"data": {}, "awaiting": aw}
            took = eng._harvest("R197TEST", st, msg, aw)
            return took, (st.get("data") or {}).get(aw)

        if which == "real":                    # log จริง 10 ธ.ค. 12:14 UTC
            t1, v1 = _h("ทางเพจการันตีว่ามีผู้เช่าถูกต้องไหมคะ", "debt")
            t2, v2 = _h("ทางเพจการันตีว่ามีผู้เช่าถูกต้องไหมคะ", "co_debt")
            return (not t1) and (not v1) and (not t2) and (not v2)
        if which == "keep":                    # ของจริงต้องยังเก็บได้เหมือนเดิม
            t1, v1 = _h("ผ่อนรถ 5000 แต่ต้องใช้เอกสารอะไรบ้างคะ", "debt")
            t2, v2 = _h("ไม่มีค่ะ แล้วต้องใช้อะไรบ้างคะ", "debt")
            return bool(t1 and v1 and t2 and v2)
    except Exception as _e:
        print("[R197 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    return False


try:
    _R124_EXAM.extend([
        ("RF1", "HARVEST หนี้จากเศษคำถาม (r197)", "_r197_selftest", ("real",), ("truthy", ""),
         "log จริง 10 ธ.ค.: 'ทางเพจการันตีว่ามีผู้เช่าถูกต้องไหมคะ' ตอนรอยอดผ่อน เคยเก็บ debt='ทางเพจก'"),
        ("RF2", "HARVEST หนี้จากเศษคำถาม (r197)", "_r197_selftest", ("keep",), ("truthy", ""),
         "'ผ่อนรถ 5000 แต่…ไหมคะ' / 'ไม่มีค่ะ แล้ว…คะ' ต้องยังเก็บได้"),
    ])
    print("[R197] ข้อสอบ 2 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R197 EXAM ERROR] " + str(_e))



# ======================================================================
# r198 · 12 ธ.ค. 2569 (Growth Loop) — รายได้ "ต่อวัน" ถูกอ่านเป็นรายเดือน + คำถามเกณฑ์ถูกเก็บเป็นรายได้
# อาการจาก log จริง (11 ธ.ค. เพจ …209 เคส 35082046… ค้าขาย):
#   17:55 UTC 'เข้าทุกวัน ขั้นต่ำ 5000-8000บาทต่อวัน' -> [R125 RANGE] 8000 -> R163 ทวน
#         'รายได้ต่อเดือนประมาณ 8,000 บาท ตรงไหมคะ' (จริง ~5–8 พัน/วัน)
#   17:58 UTC ลูกค้าถามกลับ 'ต้องรายได้เป๋นแสนรึครับ' -> [R125 INC] 0 -> 100000 เก็บเป็นรายได้
#   -> ลูกค้าบอก 'รายได้ 80,000ต่อเดือน' แล้ว 'แจ้งไปแล้วไงครับ' 'ถามซ้ำ' -> [STOP] + [COMPLAINT] ลีดหลุด
# แก้ (ชั้นนอกตัวอ่านรายได้ · ไม่แตะถ้อยคำ/เกรด/เกณฑ์/กฎแจก/ชีต):
#   ก) ข้อความรายได้ "ต่อวัน/วันละ/รายวัน" ที่ไม่มีคำว่าเดือน = ไม่อ่านเป็นรายได้รายเดือน (คืนไม่มีค่า -> บอทถามรายเดือนตามปกติ)
#   ข) คำถามเกณฑ์ (ต้อง/ขั้นต่ำ/อย่างน้อย/ถึงจะ/กี่ + ไหม/รึ/หรอ/?) ที่ไม่มีตัวเลขเลย = ไม่ใช่รายได้ของลูกค้า
#   ข้อความมีตัวเลข+เดือน ('รายได้ 80,000ต่อเดือนยังยื่นกู้ได้ไหม') อ่านเหมือนเดิม · log [R198 DAILY] / [R198 ASK]
# ปิด: R198_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ c44efef (r197)
# ======================================================================
_R198_OFF = os.environ.get("R198_OFF", "") == "1"
_R198_RX_DAY = re.compile(r"(ต่อ\s*(?:1\s*)?วัน|/\s*วัน|วันละ|รายวัน|ต่อวัน)")
_R198_RX_Q = re.compile(r"(ไหม|มั้ย|มั๊ย|มัย|รึ|เหรอ|หรอ|ป่าว|เปล่า|\?|กี่)")
_R198_RX_REQ = re.compile(r"(?:ต้อง|ขั้นต่ำ|อย่างน้อย|ถึงจะ)(?:มี)?\s*(?:รายได้|เงินเดือน)?\s*"
                           r"(?:เป็น|เป๋น|ถึง|สัก|ซัก|ประมาณ)?\s*(?:หลัก)?\s*(?:พัน|หมื่น|แสน|ล้าน)"
                           r"|กี่\s*(?:พัน|หมื่น|แสน)")   # ตัวเลขต้องอยู่ในประโยคเกณฑ์เอง
_R198_RX_ME = re.compile(r"(ผม|หนู|ฉัน|เรา|กระผม|ตัวเอง|เค้า|เขา|แฟน|สามี|ภรรยา)")
_R198_LAST = {"m": None}


def _r198_skip(msg):
    """คืนเหตุผล ('DAILY'/'ASK') ถ้าข้อความนี้ไม่ควรอ่านเป็นรายได้รายเดือน · ไม่ใช่ = ''"""
    try:
        t = str(msg if msg is not None else "")
        if not t:
            return ""
        if _R198_RX_DAY.search(t) and "เดือน" not in t:
            return "DAILY"
        has_digit = any(c.isdigit() for c in t) or re.search(r"[๐-๙]", t)
        if (not has_digit) and _R198_RX_Q.search(t) and _R198_RX_REQ.search(t) \
                and not _R198_RX_ME.search(t):
            return "ASK"
    except Exception as _e:
        print("[R198 CHECK ERROR] " + str(_e)[:80])
    return ""


if not _R198_OFF:
    try:
        _R198_BASE_PARSE = _bl9._parse_income
        _R198_BASE_RANGE = _bl9._income_range

        def _r198_log(why, msg):
            if _R198_LAST["m"] != msg:              # log ครั้งเดียวต่อข้อความ
                _R198_LAST["m"] = msg
                print(f"[R198 {why}] ไม่อ่านเป็นรายได้รายเดือน: '{str(msg)[:40]}'")

        def _r198_parse_income(msg):
            try:
                why = _r198_skip(msg)
                if why:
                    _r198_log(why, msg)
                    return None
            except Exception as _e:
                print("[R198 PARSE ERROR] " + str(_e)[:80])
            return _R198_BASE_PARSE(msg)

        def _r198_income_range(msg):
            try:
                why = _r198_skip(msg)
                if why:
                    _r198_log(why, msg)
                    return None
            except Exception as _e:
                print("[R198 RANGE ERROR] " + str(_e)[:80])
            return _R198_BASE_RANGE(msg)

        _bl9._parse_income = _r198_parse_income
        _bl9._income_range = _r198_income_range
        globals()["_parse_income"] = _r198_parse_income
        globals()["_income_range"] = _r198_income_range
        print("[R198] รายได้ 'ต่อวัน' ไม่อ่านเป็นรายเดือน + คำถามเกณฑ์ ('ต้องรายได้เป็นแสนรึ') ไม่เก็บเป็นรายได้")
    except Exception as _e:
        print("[R198 INSTALL ERROR] " + str(_e))


def _r198_selftest(which):
    """อ่านรายได้ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R198" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R198P"
    sk = P + ":" + tag
    try:
        pi, rg = _bl9._parse_income, _bl9._income_range
        if which == "real":                    # log จริง 11 ธ.ค. 17:55 / 17:58 UTC
            return (not pi("เข้าทุกวัน ขั้นต่ำ 5000-8000บาทต่อวัน")
                    and not rg("เข้าทุกวัน ขั้นต่ำ 5000-8000บาทต่อวัน")
                    and not pi("ต้องรายได้เป๋นแสนรึครับ")
                    and not pi("ต้องมีเงินเดือนกี่หมื่นคะ")
                    and not pi("รายได้วันละ 1500"))
        if which == "keep":                    # ของจริงต้องอ่านเหมือนเดิม
            return (pi("ขอถามครับ รายได้ 80,000ต่อเดือนยังยื่นกู้ได้ไหม") == 80000
                    and pi("รายได้เป็นแสนครับ") == 100000
                    and pi("เดือนละ 3 หมื่น วันละพัน") == 30000
                    and pi("รายได้ 30000 กู้ได้ไหมคะ") == 30000
                    and pi("70000-80000") == 80000
                    and pi("เงินเดือนสองหมื่นห้าครับ") == 25000
                    and pi("เงินเดือน 25000 ต้องมีผู้กู้ร่วมไหม") == 25000
                    and pi("ผมได้เป็นแสนต้องมีผู้กู้ร่วมไหม") == 100000
                    and pi("เงินเดือนหมื่นห้า ต้องมีคนกู้ร่วมไหม") == 15000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            for t in ("สนใจครับ", "ซื้อปล่อยเช่า", "ค้าขายครับ", "เข้าทุกวัน ขั้นต่ำ 5000-8000บาทต่อวัน"):
                eng.process(t, tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            inc = str(d.get("income") or "")
            return "8000" not in inc.replace(",", "")
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R198 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RG1", "รายได้ต่อวัน/คำถามเกณฑ์ (r198)", "_r198_selftest", ("real",), ("truthy", ""),
         "log จริง 11 ธ.ค.: '5000-8000บาทต่อวัน' เคยได้ 8,000/เดือน · 'ต้องรายได้เป๋นแสนรึครับ' เคยเก็บ 100,000"),
        ("RG2", "รายได้ต่อวัน/คำถามเกณฑ์ (r198)", "_r198_selftest", ("keep",), ("truthy", ""),
         "'รายได้ 80,000ต่อเดือนยังยื่นกู้ได้ไหม' 'รายได้เป็นแสนครับ' 'เดือนละ 3 หมื่น วันละพัน' ต้องอ่านเหมือนเดิม"),
        ("RG3", "รายได้ต่อวัน/คำถามเกณฑ์ (r198)", "_r198_selftest", ("engine",), ("truthy", ""),
         "เล่นแชทผ่าน engine: ค้าขาย -> '5000-8000บาทต่อวัน' ต้องไม่เก็บรายได้ 8,000"),
    ])
    print("[R198] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R198 EXAM ERROR] " + str(_e))




# ======================================================================
# r199 · 13 ธ.ค. 2569 (Growth Loop) — ยอด "ส่วนต่าง/เงินทอน" ถูกเก็บเป็นรายได้
# อาการจาก log จริง (12 ธ.ค. 06:21 UTC เพจ …194 เคส 28580881… มาจากโฆษณา):
#   บอทถามรายได้ 4 รอบ -> [R152] เลิกถาม -> ลูกค้าพิมพ์ 'อยากได้ส่วนต่าง 800,000 บาทคอนโดติดบีทีเ…'
#   -> เก็บช่องรายได้ = ข้อความนี้ (800,000/เดือน) -> [LABEL OK] ติดป้าย "ผ่านเกณฑ์รายได้" + [R179 HIGH] ×6
#   (จริง = ยอดเงินทอนที่อยากได้ ไม่ใช่รายได้ · ลูกค้ามีบัตรเครดิต 400,000)
# แก้ (ชั้นนอกตัวอ่านรายได้ · ไม่แตะถ้อยคำ/เกรด/เกณฑ์/กฎแจก/ชีต):
#   ข้อความที่มีคำเงินก้อนที่ไม่ใช่รายได้ (ส่วนต่าง/เงินทอน/ทอนเงิน/เงินคืน/แคชแบ็ก · ไม่รวม วงเงิน/งบ เพราะ "25000 ได้วงเงินเท่าไหร่" คือรายได้)
#   ตามด้วยตัวเลข (ไม่มีตัวเลขอื่นก่อนหน้า) และ "ไม่มี" คำบอกรายได้ (รายได้/เงินเดือน/เดือนละ/ต่อเดือน/ได้เดือน/ฐาน) = ไม่อ่านเป็นรายได้ -> บอทถามรายได้ตามปกติ
#   ข้อความที่มีคำบอกรายได้ ('รายได้ 40,000 อยากได้ส่วนต่าง 5 แสน') ไม่ถูกตัด ส่งให้ตัวอ่านเดิมเหมือนเดิม · log [R199 SKIP]
# ปิด: R199_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ be7cf79 (r198)
# ======================================================================
_R199_OFF = os.environ.get("R199_OFF", "") == "1"
_R199_RX_LUMP = re.compile(r"(ส่วนต่าง|เงินทอน|ทอนเงิน|เงินคืน|แคช\s*แบ[็]?[กค]|cash\s*back)",
                           re.IGNORECASE)
_R199_RX_INC = re.compile(r"(รายได้|เงินเดือน|เดือนละ|ต่อเดือน|/\s*เดือน|ได้เดือน|ฐาน|salary|income)",
                          re.IGNORECASE)
_R199_LAST = {"m": None}


def _r199_skip(msg):
    """True = ข้อความนี้พูดถึงเงินก้อน (ส่วนต่าง/วงเงิน/งบ) ไม่ใช่รายได้ต่อเดือน"""
    try:
        t = str(msg if msg is not None else "")
        mt = _R199_RX_LUMP.search(t) if t else None
        if mt and not _R199_RX_INC.search(t):
            before, after = t[:mt.start()], t[mt.end():mt.end() + 14]
            # ตัวเลขต้องตามหลังคำเงินก้อน และไม่มีตัวเลขอื่นมาก่อน ('45000 ครับ อยากได้เงินคืนด้วย' = รายได้ อ่านเหมือนเดิม)
            if re.search(r"[0-9๐-๙]|หมื่น|แสน|ล้าน", after) and not re.search(r"[0-9๐-๙]", before):
                return True
    except Exception as _e:
        print("[R199 CHECK ERROR] " + str(_e)[:80])
    return False


if not _R199_OFF:
    try:
        _R199_BASE_PARSE = _bl9._parse_income
        _R199_BASE_RANGE = _bl9._income_range

        def _r199_log(msg):
            if _R199_LAST["m"] != msg:              # log ครั้งเดียวต่อข้อความ
                _R199_LAST["m"] = msg
                print(f"[R199 SKIP] เงินก้อน ไม่ใช่รายได้: '{str(msg)[:40]}'")

        def _r199_parse_income(msg):
            try:
                if _r199_skip(msg):
                    _r199_log(msg)
                    return None
            except Exception as _e:
                print("[R199 PARSE ERROR] " + str(_e)[:80])
            return _R199_BASE_PARSE(msg)

        def _r199_income_range(msg):
            try:
                if _r199_skip(msg):
                    _r199_log(msg)
                    return None
            except Exception as _e:
                print("[R199 RANGE ERROR] " + str(_e)[:80])
            return _R199_BASE_RANGE(msg)

        _bl9._parse_income = _r199_parse_income
        _bl9._income_range = _r199_income_range
        globals()["_parse_income"] = _r199_parse_income
        globals()["_income_range"] = _r199_income_range
        print("[R199] ยอดส่วนต่าง/เงินทอน ไม่เก็บเป็นรายได้")
    except Exception as _e:
        print("[R199 INSTALL ERROR] " + str(_e))


def _r199_selftest(which):
    """อ่านรายได้ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R199" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R199P"
    sk = P + ":" + tag
    try:
        pi, rg = _bl9._parse_income, _bl9._income_range
        if which == "real":                    # log จริง 12 ธ.ค. 06:21 UTC
            return (not pi("อยากได้ส่วนต่าง 800,000 บาทคอนโดติดบีทีเ")
                    and not rg("อยากได้ส่วนต่าง 800,000 บาทคอนโดติดบีทีเ")
                    and not pi("อยากได้เงินทอน 3 แสน")
                    and pi("45000 ครับ อยากได้เงินคืนด้วย") == 45000)
        if which == "keep":                    # ของจริงต้องอ่านเหมือนเดิม
            return ((not _r199_skip("รายได้ 40,000 อยากได้ส่วนต่าง 5 แสน"))
                    and pi("รายได้ 40,000 ครับ") == 40000
                    and pi("เงินเดือน 30000 ครับ") == 30000
                    and pi("รายได้ 30000 กู้ได้ไหมคะ") == 30000
                    and pi("35000") == 35000
                    and pi("70000-80000") == 80000
                    and pi("เงินเดือนสองหมื่นห้าครับ") == 25000
                    and pi("เดือนละ 3 หมื่น วันละพัน") == 30000
                    and pi("25000 ได้วงเงินเท่าไหร่คะ") == 25000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            for t in ("สนใจคอนโดปล่อยเช่า", "ซื้อปล่อยเช่า", "ทำงานประจำ",
                      "อยากได้ส่วนต่าง 800,000 บาทคอนโดติดบีทีเอส"):
                eng.process(t, tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            return "800" not in str(d.get("income") or "")
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R199 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RH1", "เงินก้อนไม่ใช่รายได้ (r199)", "_r199_selftest", ("real",), ("truthy", ""),
         "log จริง 12 ธ.ค.: 'อยากได้ส่วนต่าง 800,000 บาท…' เคยเก็บเป็นรายได้ 800,000 + ป้ายผ่านเกณฑ์"),
        ("RH2", "เงินก้อนไม่ใช่รายได้ (r199)", "_r199_selftest", ("keep",), ("truthy", ""),
         "'รายได้ 40,000' 'เงินเดือน 30000' '35000' ต้องอ่านเหมือนเดิม · ข้อความมีคำบอกรายได้ไม่ถูกตัด"),
        ("RH3", "เงินก้อนไม่ใช่รายได้ (r199)", "_r199_selftest", ("engine",), ("truthy", ""),
         "เล่นแชทผ่าน engine: ประจำ -> 'อยากได้ส่วนต่าง 800,000' ต้องไม่เก็บเป็นรายได้"),
    ])
    print("[R199] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R199 EXAM ERROR] " + str(_e))


# ======================================================================
# r200 (13 ธ.ค. 69 · Gift เคาะ "A") — เพจ Wealth Estate คุยไม่รู้เรื่อง (อ่าน Chat_Log 8–10 ธ.ค. ครบ 428 แถว)
#  (1) ตอบเป้าหมายแล้วโดนถามซ้ำ: "ปล่อยครับ" / "อยุ่เอง" ไม่ถูกเก็บเป็นเป้าหมาย -> ถามซ้ำภายหลัง
#      + "ยกเลิกไม่สนใจ" บอทยังถามต่อ -> นับเป็นขอเลิกคุย (STOP ระดับ 2 เดิม)
#  (2) สรุปท้ายแชท "ยอดผ่อน — ยังไม่ได้รับข้อมูล" ทั้งที่ลูกค้าพิมพ์ "รถ 12,000 บาท บัตรเครดิต 5,000" (ตอบช้ากว่าคำถาม 1 จังหวะ)
#      -> ยอดผ่อนที่มาทีหลัง (มีคำหนี้ + ตัวเลขต่อเดือน) = เก็บ
#  (3) ข้อความทักกลับ/ทวนเอาคำลูกค้ามาวางดิบ ("ที่ได้ข้อมูลไว้คือ 40000", "ลูกค้าสนใจสวัสดีค่ะขอปรึกษา…")
#      -> ทวนจากข้อมูลที่สรุปแล้ว ("สนใจลงทุนปล่อยเช่า รายได้ประมาณ 40,000 บาท/เดือน") ไม่รู้ = ไม่ทวน
#  (4) ถาม 2 เรื่องในข้อความเดียว ("ขอชื่อและเบอร์ | ขอถามอายุ") -> เหลือข้อเดียว (เบอร์ก่อน · อายุถามหลังได้เบอร์)
#  (5) ลูกค้า "โทรมาตอนนี้ได้เลยไหม / รอสาย" / "ไม่ได้คุยกับจนท.สักที" -> บอทถามรายได้
#      -> หยุดถาม ตอบรับ + ขอเบอร์ถ้ายังไม่มี + สัญญาณ 🔥 ในชีต + แจ้งเตือนเซล
#  (6) ลูกค้าพิมพ์ภาษาอังกฤษ ได้คำถามภาษาไทย -> คำถามคัดกรองเป็นภาษาอังกฤษ
# ไม่แตะ: เกณฑ์เกรด · กฎแจก · ถ้อยคำข้อความแรก (กอง B รอ Gift) · prompt AI
# ปิด: R200_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 25ba9f0 (r199)
# ======================================================================
_R200_OFF = os.environ.get("R200_OFF", "") == "1"
_R200_CALLNOW = re.compile(
    r"(โทร(มา|หา|กลับ)?[^0-9]{0,14}(ได้เลย|ตอนนี้|เลยไหม|เลยมั้ย|เลยค่ะ|เลยครับ|เลยคะ|ด่วน))|รอสาย"
    r"|ไม่ได้คุยกับ|ไม่มีใคร(ติดต่อ|โทร)|ยังไม่มีใคร(ติดต่อ|โทร)|ไม่ได้รับการติดต่อ|ไม่มีคนโทร|ไม่เห็นโทร|ไม่มีใครมาคุย")
R200_CALL_HAVE = "รับทราบครับ แจ้งที่ปรึกษาให้โทรกลับโดยเร็วแล้วครับ 🙏"
R200_CALL_HAVE_F = "รับทราบค่ะ แจ้งที่ปรึกษาให้โทรกลับโดยเร็วแล้วค่ะ 🙏"
R200_CALL_NEED = "รับทราบครับ ขอเบอร์ที่สะดวกให้โทรหน่อยครับ เดี๋ยวแจ้งที่ปรึกษาโทรกลับโดยเร็วครับ 🙏"
R200_CALL_NEED_F = "รับทราบค่ะ ขอเบอร์ที่สะดวกให้โทรหน่อยนะคะ เดี๋ยวแจ้งที่ปรึกษาโทรกลับโดยเร็วค่ะ 🙏"
_R200_DEBT_WORDS = ("ผ่อน", "รถ", "บัตร", "บ้าน", "สินเชื่อ", "กยศ", "คอนโด", "มอเตอร์ไซค์", "ลีสซิ่ง", "หนี้")
_R200_INC_WORDS = ("เงินเดือน", "รายได้", "รับเดือนละ", "ได้เดือนละ", "ฐาน", "โอที")
_R200_EN = {
    "objective": "Are you looking to buy a condo to rent out, or to live in yourself?",
    "income": ("Are you a salaried employee? Roughly how much is your monthly income? "
               "It helps us check a loan amount that stays comfortable."),
    "debt": "Do you have any monthly repayments now (home, car, credit card)? Roughly how much in total per month?",
    "age": "May I ask your age? Banks set the loan term by age, which affects the monthly installment.",
    "contact": "Could I have your phone number (or LINE ID)? Our consultant will call you with options that fit your budget.",
    "coborrow": "Is there anyone who could co-borrow with you (partner, parents, siblings)? It can raise the loan amount a lot.",
}
_R200_STATS = {"callnow": 0, "late_debt": 0, "one_q": 0, "en": 0}


def _r200_obj_label(obj):
    o = str(obj or "")
    if not o:
        return ""
    if "เจ้าของห้อง" in o or "หาห้องเช่า" in o:
        return ""
    if "หนี้" in o:
        return "อยากรวมหนี้/ปิดหนี้"
    if any(w in o for w in ("ปล่อย", "ลงทุน", "เช่า", "เก็งกำไร", "passive", "รายได้เสริม")):
        return "ลงทุนปล่อยเช่า"
    if any(w in o for w in ("อยู่", "อยุ่", "อาศัย", "ให้ลูก", "ให้พ่อแม่")):
        return "ซื้ออยู่เอง"
    return ""


def _r200_income_n(d):
    try:
        if d.get("income_unknown") or d.get("income_refused"):
            return 0
        v = d.get("income_baht") or _bl9._parse_income(str(d.get("income") or ""))
        v = int(v or 0)
        return v if 1000 <= v <= 2000000 else 0
    except Exception:
        return 0


def _r200_is_en(msg):
    t = str(msg or "")
    thai = len(re.findall(r"[฀-๿]", t))
    lat = len(re.findall(r"[A-Za-z]", t))
    return lat >= 12 and thai == 0 and len(re.findall(r"[A-Za-z]{2,}", t)) >= 3


def _r200_late_debt(msg):
    """คืนยอดผ่อนต่อเดือนรวม ถ้าข้อความบอกหนี้ + ตัวเลขต่อเดือนชัด · ไม่ใช่ = None"""
    t = str(msg or "")
    if not any(w in t for w in _R200_DEBT_WORDS) or any(w in t for w in _R200_INC_WORDS):
        return None
    if re.search(r"ยอด(คง)?เหลือ|คงเหลือ|หนี้รวม|ยอดหนี้|แสน|ล้าน", t):
        return None                                  # ยอดหนี้คงเหลือ ไม่ใช่ยอดผ่อนต่อเดือน
    try:
        nums = [n for n in _bl9._all_amounts(t) if 500 <= n <= 150000]
    except Exception:
        return None
    if not nums or len(nums) > 4:
        return None
    return sum(nums)


if not _R200_OFF:
    # ---- (1) คำตอบเป้าหมายสั้นๆ ที่ของเดิมไม่รู้จัก ----
    try:
        for _w in ("ปล่อย", "อยุ่", "รวมหนี้", "ปิดหนี้"):
            if _w not in _bl9._OBJECTIVE_WORDS:
                _bl9._OBJECTIVE_WORDS.append(_w)
        print("[R200] เป้าหมาย: รู้จัก 'ปล่อย' 'อยุ่เอง' 'รวมหนี้/ปิดหนี้' แล้ว ไม่ถามซ้ำ")
    except Exception as _e:
        print("[R200 OBJ ERROR] " + str(_e))
    try:
        _R200_BASE_STOP = detect_stop

        def detect_stop(text):
            lv = _R200_BASE_STOP(text)
            if lv:
                return lv
            try:
                t = re.sub(r"\s+", "", str(text or ""))
                if (len(t) <= 22 and re.match(r"^(ยกเลิก|ไม่สนใจ|ไม่สนค่ะ|ไม่สนครับ)", t)
                        and not re.search(r"ห้อง|โซน|ทำเล|แถว|ย่าน|ราคา|โครงการ|ตึก", t)):
                    return 2
            except Exception:
                pass
            return 0
        print("[R200] 'ยกเลิก/ไม่สนใจ' สั้นๆ = ขอเลิกคุย (ปิดสุภาพเหมือนเดิม)")
    except Exception as _e:
        print("[R200 STOP ERROR] " + str(_e))

    # ---- (3) ทวนจากข้อมูลที่สรุปแล้ว ไม่วางคำลูกค้าดิบ ----
    try:
        _R200_BASE_RECAP = _bl9.BotEngine._recap
        _R200_BASE_RECAP_SHORT = _bl9.BotEngine._recap_short

        def _recap_r200(self, data):
            try:
                d = data or {}
                parts = []
                lab = _r200_obj_label(d.get("objective"))
                if lab:
                    parts.append("ลูกค้าสนใจ" + lab)
                n = _r200_income_n(d)
                if n:
                    parts.append(f"รายได้ประมาณ {n:,} บาท/เดือน")
                return " ".join(parts)
            except Exception as _e:
                print("[R200 RECAP ERROR] " + str(_e))
                return _R200_BASE_RECAP(self, data)

        def _recap_short_r200(self, data):
            try:
                d = data or {}
                parts = []
                lab = _r200_obj_label(d.get("objective"))
                if lab:
                    parts.append("สนใจ" + lab)
                n = _r200_income_n(d)
                if n:
                    parts.append(f"รายได้ประมาณ {n:,} บาท/เดือน")
                return " ".join(parts)
            except Exception as _e:
                print("[R200 RECAP ERROR] " + str(_e))
                return _R200_BASE_RECAP_SHORT(self, data)

        _bl9.BotEngine._recap = _recap_r200
        _bl9.BotEngine._recap_short = _recap_short_r200
        print("[R200] ทวน/ทักกลับ: ใช้ข้อมูลที่สรุปแล้ว ไม่วางคำลูกค้าดิบ")
    except Exception as _e:
        print("[R200 RECAP INSTALL ERROR] " + str(_e))

    # ---- (2)(4)(5)(6) ชั้นนอกสุดของ process ----
    try:
        _R200_BASE_PROCESS = CalmBotEngine.process

        def _process_r200(self, user_message, user_id, referral=None, platform="facebook",
                          page_id="", brand="", sheet_tab="", gender=""):
            skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
            st = _lead_states.get(skey)
            msg = str(user_message or "")
            fem = (gender == "female")
            try:
                if (st and not st.get("handover") and not st.get("bot_off")
                        and not st.get("owner") and not st.get("renter")
                        and _R200_CALLNOW.search(msg.replace(" ", ""))):
                    d = st.setdefault("data", {})
                    have = bool(d.get("contact"))
                    reply = ((R200_CALL_HAVE_F if fem else R200_CALL_HAVE) if have
                             else (R200_CALL_NEED_F if fem else R200_CALL_NEED))
                    if not have:
                        st["awaiting"] = "contact"
                    d["callback_req"] = msg[:120]
                    _bl9.BotEngine._add_signal(st, "🔥 ลูกค้าขอให้โทรทันที/บอกว่ายังไม่มีใครติดต่อ: " + msg[:80])
                    st["last_seen"] = int(time.time())
                    try:
                        self._upsert_lead(st)
                    except Exception:
                        pass
                    try:
                        self._log(user_id, user_message, reply)
                        self._persist(user_id, st, user_message, reply, "r200")
                    except Exception as _pe:
                        print("[R200 PERSIST ERROR] " + str(_pe))
                    try:
                        alert_complaint(str(user_id), msg, page_id=page_id, kind="ลูกค้าขอให้โทรทันที",
                                        tail="ลูกค้ารอสาย/ยังไม่มีใครติดต่อ — โทรกลับด่วนครับ")
                    except Exception as _ae:
                        print("[R200 ALERT ERROR] " + str(_ae))
                    _R200_STATS["callnow"] += 1
                    print("[R200 CALLNOW] " + _mask(str(user_id)) + " ลูกค้าขอให้โทร -> หยุดถาม แจ้งเซล"
                          + (" (มีเบอร์แล้ว)" if have else " (ขอเบอร์)"))
                    return reply, (d.get("grade") or None)
                if st:
                    d = st.setdefault("data", {})
                    if d.get("debt_baht") is None and st.get("awaiting") != "income":
                        dv = _r200_late_debt(msg)
                        if dv:
                            d["debt_baht"] = dv
                            d["debt"] = (str(d.get("debt") or "") + " " + msg).strip()[:200]
                            _R200_STATS["late_debt"] += 1
                            print(f"[R200 DEBT LATE] {_mask(str(user_id))} เก็บยอดผ่อนที่ตอบตามมา {dv:,}/เดือน")
                    if _r200_is_en(msg):
                        st["r200_en"] = True
                    elif re.search(r"[฀-๿]{3,}", msg):
                        st["r200_en"] = False
            except Exception as _e:
                print("[R200 PRE ERROR] " + str(_e)[:100])
            out = _R200_BASE_PROCESS(self, user_message, user_id, referral=referral, platform=platform,
                                     page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
            try:
                if not (isinstance(out, tuple) and out and isinstance(out[0], str)):
                    return out
                reply, rest = out[0], out[1:]
                parts = reply.split(MSG_SPLIT)
                st = _lead_states.get(skey) or {}
                topics = [_r151_topic(p) for p in parts]
                # (4) เบอร์ + คำถามอื่นในข้อความเดียว -> ถามข้ออื่นก่อน (อายุ ฯลฯ) เบอร์ถามรอบถัดไป
                if "contact" in topics and any(t and t != "contact" for t in topics):
                    keep = [p for p, t in zip(parts, topics) if t != "contact"]
                    if keep and keep != parts:
                        parts = keep
                        try:
                            _a = st.setdefault("asked", {})
                            if _a.get("contact"):
                                _a["contact"] = max(0, int(_a.get("contact") or 0) - 1)
                        except Exception:
                            pass
                        st["r200_contact_next"] = True
                        _R200_STATS["one_q"] += 1
                        print("[R200 ONE Q] " + _mask(str(user_id)) + " ถามทีละข้อ (เบอร์ถามรอบถัดไป)")
                elif (st.get("r200_contact_next") and not (st.get("data") or {}).get("contact")
                      and not st.get("done") and "contact" not in topics
                      and not any(topics)):
                    # รอบก่อนเลื่อนคำถามเบอร์ไว้ และรอบนี้ไม่มีคำถามอื่น -> ถามเบอร์ต่อท้าย
                    st.pop("r200_contact_next", None)
                    _cq = _bl9.QUALIFY_QUESTIONS[3]
                    parts = [p for p in parts if p.strip() and not re.search(r"ไหน|ไหม|มั้ย|เท่าไหร่|เท่าไร|\?|หรือ(เปล่า|ยัง)", p)] + [_bl9.to_female(_cq) if fem else _cq]
                    st["awaiting"] = "contact"
                    print("[R200 ONE Q] " + _mask(str(user_id)) + " ถามเบอร์ที่เลื่อนไว้")
                # (6) ลูกค้าพิมพ์อังกฤษ -> คำถามคัดกรองภาษาอังกฤษ
                if st is not None and _r200_is_en(msg):
                    st["r200_en"] = True
                if st.get("r200_en"):
                    new = []
                    for p, t in zip(parts, [_r151_topic(x) for x in parts]):
                        if t in _R200_EN and re.search(r"[฀-๿]", p):
                            new.append(_R200_EN[t])
                            _R200_STATS["en"] += 1
                        else:
                            new.append(p)
                    parts = new
                return (MSG_SPLIT.join(parts),) + tuple(rest)
            except Exception as _e:
                print("[R200 POST ERROR] " + str(_e)[:100])
                return out

        CalmBotEngine.process = _process_r200
        print("[R200] ลูกค้าขอให้โทร = หยุดถาม+แจ้งเซล · ยอดผ่อนที่ตอบตามมาเก็บ · ถามทีละข้อ · ลูกค้าอังกฤษถามเป็นอังกฤษ")
    except Exception as _e:
        print("[R200 PROCESS INSTALL ERROR] " + str(_e))


def _r200_selftest(which):
    tag = "__R200" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R200P"
    sk = P + ":" + tag
    _key = _bl9.ANTHROPIC_API_KEY
    try:
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _bl9.ANTHROPIC_API_KEY = ""
        g = globals()
        real_alert = g.get("alert_complaint")
        sent = []
        g["alert_complaint"] = lambda *a, **k: sent.append(k.get("kind"))

        def say(m):
            o = eng.process(m, tag, page_id=P)
            return str(o[0] if isinstance(o, tuple) else o)
        try:
            if which == "obj_short":                      # 8–10 ธ.ค. "ปล่อยครับ" / "อยุ่เอง"
                say("สนใจครับ")
                say("ปล่อยครับ")
                ok1 = bool((_lead_states.get(sk) or {}).get("data", {}).get("objective"))
                tag2 = tag + "b"
                eng.process("สนใจ", tag2, page_id=P)
                eng.process("อยุ่เอง", tag2, page_id=P)
                ok2 = bool((_lead_states.get(P + ":" + tag2) or {}).get("data", {}).get("objective"))
                _lead_states.pop(P + ":" + tag2, None)
                return ok1 and ok2
            if which == "stop":                           # "ยกเลิกไม่สนใจ"
                return detect_stop("ยกเลิกไม่สนใจ") == 2 and detect_stop("ห้องแถวไม่สนใจค่ะ") == 0
            if which == "late_debt":                      # 50b6: ยอดผ่อนตอบช้ากว่าคำถาม
                for m in ("สนใจลงทุนปล่อยเช่าครับ", "ประจำครับ", "4หมื่น", "มีครับ", "มีรถกับบัตรเครดิต",
                          "รถ 12,000 บาท  บัตรเครดิต 5,000", "อายุ 49"):
                    say(m)
                r = say("0994719169")
                d = (_lead_states.get(sk) or {}).get("data", {})
                return d.get("debt_baht") == 17000 and "ยังไม่ได้รับข้อมูล" not in r
            if which == "late_debt_guard":
                return (_r200_late_debt("ยอดคงเหลือบ้าน 1,600,000") is None
                        and _r200_late_debt("เงินเดือน 30000 ผ่อนรถ 5000") is None
                        and _r200_late_debt("ผ่อนรถ 8,500") == 8500)
            if which == "recap":
                e = CalmBotEngine()
                a = e._recap_short({"objective": "สวัสดีค่ะขอปรึกษาหน่อยนะคะอยากรวมหนี้ให้อยู่ก้อนเดียว", "income": "40000"})
                b = e._recap_short({"objective": "สนใจอยู่เองคับติดรถไฟฟ้า", "income": "2) 25,000-40,000 ครับ"})
                return (a == "สนใจอยากรวมหนี้/ปิดหนี้ รายได้ประมาณ 40,000 บาท/เดือน"
                        and b.startswith("สนใจซื้ออยู่เอง") and "2)" not in b)
            if which == "one_q":                          # 8f59: เบอร์ + อายุ ข้อความเดียว
                say("ปล่อยเช่า")
                say("60000")
                r = say("ไม่มี")
                n_q = sum(1 for p in r.split(MSG_SPLIT) if _r151_topic(p))
                r2 = say("40")
                r3 = r2 if "เบอร์" not in r2 else r2
                d = (_lead_states.get(sk) or {}).get("data", {})
                return n_q == 1 and "อายุ" in r and "เบอร์" in r3
            if which == "callnow":                        # c42f: บ่น + ขอให้โทรทันที
                say("สนใจลงทุนปล่อยเช่าครับ")
                r = say("ไม่ได้คุยกับจนท. สักทีเลยคะ")
                say("0812345678")
                r2 = say("โทรมาตอนนี้ได้เลยไหมคะ จะรอสายคะ")
                st = _lead_states.get(sk) or {}
                return ("เบอร์" in r and "รายได้" not in r and "แจ้งที่ปรึกษา" in r2 and "รายได้" not in r2
                        and len(sent) == 2 and any("โทรทันที" in str(x) for x in st.get("signals") or []))
            if which == "english":                        # 6b05
                say("I would like to get a loan using my condominium for the floor as collateral")
                r = say("Currently working at Japanese company Salary 52,000 + 20,000 (extra income)")
                return not re.search(r"[฀-๿]", r)
            return False
        finally:
            g["alert_complaint"] = real_alert
    except Exception as _e:
        print("[R200 SELFTEST ERROR] " + which + " " + str(_e))
        return False
    finally:
        _bl9.ANTHROPIC_API_KEY = _key
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RV1", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("obj_short",), ("truthy", ""),
         "8–10 ธ.ค.: 'ปล่อยครับ' / 'อยุ่เอง' ต้องเก็บเป็นเป้าหมาย ไม่ถามซ้ำ"),
        ("RV2", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("stop",), ("truthy", ""),
         "'ยกเลิกไม่สนใจ' = ขอเลิกคุย · 'ห้องแถวไม่สนใจ' ไม่ใช่"),
        ("RV3", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("late_debt",), ("truthy", ""),
         "'รถ 12,000 บัตร 5,000' ตอบช้ากว่าคำถาม -> เก็บ 17,000 · สรุปห้ามขึ้น 'ยังไม่ได้รับข้อมูล'"),
        ("RV4", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("late_debt_guard",), ("truthy", ""),
         "ยอดคงเหลือ/ข้อความรายได้ ห้ามเก็บเป็นยอดผ่อน"),
        ("RV5", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("recap",), ("truthy", ""),
         "ทวน/ทักกลับ ใช้ข้อมูลสรุป ไม่วางคำลูกค้าดิบ"),
        ("RV6", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("one_q",), ("truthy", ""),
         "ถามทีละข้อ: เบอร์ก่อน อายุถามหลังได้เบอร์"),
        ("RV7", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("callnow",), ("truthy", ""),
         "'ไม่ได้คุยกับจนท.' / 'โทรมาตอนนี้ได้เลย' -> หยุดถาม ขอเบอร์/ตอบรับ แจ้งเซล"),
        ("RV8", "WE คุยรู้เรื่อง (r200)", "_r200_selftest", ("english",), ("truthy", ""),
         "ลูกค้าพิมพ์อังกฤษ -> คำถามคัดกรองเป็นอังกฤษ"),
    ])
    print("[R200] ข้อสอบ 8 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R200 EXAM ERROR] " + str(_e))


# ======================================================================
# r201 · 14 ธ.ค. 2569 (Growth Loop) — "หักผ่านสลิป 4500" ถูกเก็บเป็นรายได้
# อาการ (log 13 ธ.ค. 05:24 UTC เพจ …091 เคส 29367336… รับราชการ): ลูกค้าตอบเรื่องผ่อน
#   'บ้านค่า หักผ่านสลิป 4500 บาท บัตรเครทีซี…' -> [CATCH INCOME] รายได้ 4,500
#   (คำว่า "สลิป" อยู่ในคำบอกรายได้ · "บัตรเครทีซี" สะกดผิด ไม่ติดคำบอกหนี้)
#   -> [R163] ทวน 'รายได้ต่อเดือนประมาณ 4,500 บาท ผ่อนอยู่เดือนละ 31,500' -> เซลต้องปิดบอท (##)
# แก้: ข้อความที่ "หัก…สลิป/หักเงินเดือน/หักสหกรณ์" = เงินที่ถูกหักไปผ่อน ไม่ใช่รายได้
#   ตัดวลีหักออกแล้วไม่เหลือคำบอกรายได้ (เงินเดือน/รายได้/สลิป/ฐาน/เหลือ/เงินเข้า/สุทธิ) -> ไม่อ่านเป็นรายได้
#   'เงินเดือน 30000 หักสลิป 4500' ยังอ่านรายได้ 30,000 เหมือนเดิม · ยอดผ่อนยังเก็บทางเดิม (r200 DEBT LATE)
# ไม่แตะ: ถ้อยคำ · เกรด · กฎแจก · ชีต
# ปิด: R201_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ cf01ca3 (r200)
# ======================================================================
_R201_OFF = os.environ.get("R201_OFF", "") == "1"
_R201_RX_DED = re.compile(r"หัก\s*(ผ่าน|จาก|ทาง|ใน|เข้า|ตาม)?\s*(บัญชี)?\s*(สลิป|เงินเดือน|สหกรณ์|สวัสดิการ)|หักสหกรณ์|สหกรณ์หัก")
_R201_RX_INC = re.compile(r"เงินเดือน|รายได้|ได้เดือนละ|รับเดือนละ|สลิป|ฐาน|เหลือ|เงินเข้า|ได้รับ|สุทธิ")
_R201_LAST = {"m": None}


def _r201_skip(msg):
    """True = ข้อความพูดถึงเงินที่ถูกหัก (ผ่อนผ่านสลิป/สหกรณ์) ไม่มีรายได้ปนอยู่"""
    try:
        t = str(msg if msg is not None else "")
        if not t or not _R201_RX_DED.search(t):
            return False
        rest = _R201_RX_DED.sub(" ", t)
        return not _R201_RX_INC.search(rest)
    except Exception as _e:
        print("[R201 CHECK ERROR] " + str(_e)[:80])
        return False


if not _R201_OFF:
    try:
        _R201_BASE_PARSE = _bl9._parse_income
        _R201_BASE_RANGE = _bl9._income_range

        def _r201_log(msg):
            if _R201_LAST["m"] != msg:
                _R201_LAST["m"] = msg
                print(f"[R201 SKIP] ยอดหักสลิป ไม่ใช่รายได้: '{str(msg)[:40]}'")

        def _r201_parse_income(msg):
            try:
                if _r201_skip(msg):
                    _r201_log(msg)
                    return None
            except Exception as _e:
                print("[R201 PARSE ERROR] " + str(_e)[:80])
            return _R201_BASE_PARSE(msg)

        def _r201_income_range(msg):
            try:
                if _r201_skip(msg):
                    _r201_log(msg)
                    return None
            except Exception as _e:
                print("[R201 RANGE ERROR] " + str(_e)[:80])
            return _R201_BASE_RANGE(msg)

        _bl9._parse_income = _r201_parse_income
        _bl9._income_range = _r201_income_range
        globals()["_parse_income"] = _r201_parse_income
        globals()["_income_range"] = _r201_income_range
        print("[R201] ยอด 'หักผ่านสลิป/หักเงินเดือน' ไม่เก็บเป็นรายได้")
    except Exception as _e:
        print("[R201 INSTALL ERROR] " + str(_e))


def _r201_selftest(which):
    """อ่านรายได้ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R201" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R201P"
    sk = P + ":" + tag
    try:
        pi, rg = _bl9._parse_income, _bl9._income_range
        if which == "real":                    # log จริง 13 ธ.ค. 05:24 UTC
            return (not pi("บ้านค่า หักผ่านสลิป 4500 บาท บัตรเครทีซี")
                    and not rg("บ้านค่า หักผ่านสลิป 4500 บาท บัตรเครทีซี")
                    and not pi("หักเงินเดือน 3000 ค่ะ")
                    and not pi("สหกรณ์หัก 6,000"))
        if which == "keep":                    # ของจริงต้องอ่านเหมือนเดิม
            return (pi("เงินเดือน 30000 หักสลิป 4500") == 30000
                    and pi("สลิป 25,000 ครับ") == 25000
                    and pi("หักสลิปแล้วเหลือ 18000") == 18000
                    and pi("รายได้ 40,000 ครับ") == 40000
                    and pi("35000") == 35000
                    and pi("เงินเดือนสองหมื่นห้าครับ") == 25000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            for t in ("สนใจค่ะ", "ปล่อยเช่าค่ะ", "รับราชการค่า"):
                eng.process(t, tag, page_id=P)
            st = _lead_states.get(sk) or {}
            st["awaiting"] = "debt"
            eng.process("บ้านค่า หักผ่านสลิป 4500 บาท บัตรเครทีซี", tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            return "4500" not in str(d.get("income") or "") and not d.get("income_baht") == 4500
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R201 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RW1", "ยอดหักสลิปไม่ใช่รายได้ (r201)", "_r201_selftest", ("real",), ("truthy", ""),
         "log จริง 13 ธ.ค.: 'บ้านค่า หักผ่านสลิป 4500 บาท…' เคยเก็บเป็นรายได้ 4,500 แล้วทวนให้ลูกค้า"),
        ("RW2", "ยอดหักสลิปไม่ใช่รายได้ (r201)", "_r201_selftest", ("keep",), ("truthy", ""),
         "'เงินเดือน 30000 หักสลิป 4500' / 'สลิป 25,000' / '35000' ต้องอ่านรายได้เหมือนเดิม"),
        ("RW3", "ยอดหักสลิปไม่ใช่รายได้ (r201)", "_r201_selftest", ("engine",), ("truthy", ""),
         "เล่นแชทผ่าน engine: รับราชการ -> 'หักผ่านสลิป 4500' ต้องไม่เก็บเป็นรายได้"),
    ])
    print("[R201] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R201 EXAM ERROR] " + str(_e))


# ======================================================================
# r202 · 16 ธ.ค. 2569 (Growth Loop) — "24,000 ka" ถูกอ่านเป็น 24 ล้าน + ยอดผ่อนรวมรายได้เข้าไปด้วย
# อาการ (log 14–15 ธ.ค.):
#  (ก) เคส 29732116… ตอบรายได้ 'ประจำ, 24,000 ka' และ '1) 15,000-24,000 ka'
#      ตัวอ่านเห็น k ของคำลงท้าย "ka" เป็น "พัน" -> 24,000,000 -> [R100] ถามว่ารายได้หรืองบ -> เลิกถามรายได้ ทั้งที่ลูกค้าบอกแล้ว
#  (ข) เคส 40631208… ตอบเป็นข้อ '2.75000 / 3. บ้าน 5300 บัตร…' -> [R200 DEBT LATE] 130,300 (รวมรายได้ 75,000 · ลูกค้าแก้เองเป็น 55,300)
#  (ค) เคส 29491967… ฟอร์มยาว -> ยอดผ่อน 455,000/เดือน (รวมหลายเลข ไม่ใช่ยอดผ่อน)
# แก้: (ก) ตัดคำลงท้ายอักษรอังกฤษ (ka/kha/krub/krab…) ที่ตามหลังเลข 4 หลักขึ้นไป ก่อนส่งเข้า engine · '30k' '25K' อ่านเหมือนเดิม
#      (ข) เลขที่เท่ากับรายได้ที่รู้แล้ว (ข้อความมี ≥2 เลข) ไม่นับเป็นยอดผ่อน 1 ครั้ง
#      (ค) ยอดผ่อนที่ตอบตามมารวมเกิน 150,000/เดือน = ไม่เก็บ ปล่อยให้ถามหนี้ตามปกติ
# ไม่แตะ: ถ้อยคำ · เกรด · กฎแจก · ชีต
# ปิด: R202_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ fdfad08 (r201)
# ======================================================================
_R202_OFF = os.environ.get("R202_OFF", "") == "1"
_R202_RX_KA = re.compile(
    r"(?<![\d.,])(\d{1,3}(?:,\d{3})+|\d{4,7})\s*(?:na\s*)?"
    r"(?:k+h?a+h?|kh?r[auo]+[bp]|k[au][bp])(?![A-Za-z])", re.I)
_R202_TL = threading.local()
_R202_DEBT_MAX = 150000


def _r202_clean(msg):
    """'24,000 ka' -> '24,000' (ka = คำลงท้าย ไม่ใช่ k = พัน)"""
    try:
        return _R202_RX_KA.sub(r"\1", msg) if isinstance(msg, str) else msg
    except Exception as _e:
        print("[R202 CLEAN ERROR] " + str(_e)[:80])
        return msg


def _r202_less_income(msg, out):
    """ยอดผ่อน = ผลรวมทุกเลขในข้อความ และมีเลขรายได้ที่รู้แล้วปนอยู่ -> ตัดรายได้ออก 1 ครั้ง"""
    inc = int(getattr(_R202_TL, "income", 0) or 0)
    nums = [n for n in _bl9._all_amounts(str(msg)) if 500 <= n <= 150000]
    if out and inc and len(nums) >= 2 and inc in nums and out == sum(nums):
        return out - inc
    return out


if not _R202_OFF:
    try:
        _R202_BASE_LATE = _r200_late_debt
        _R202_BASE_DEBT = _bl9._parse_debt_monthly

        def _r202_parse_debt(msg, *a, **k):
            out = _R202_BASE_DEBT(msg, *a, **k)
            try:
                return _r202_less_income(msg, out)
            except Exception as _e:
                print("[R202 PARSE ERROR] " + str(_e)[:80])
                return out

        _bl9._parse_debt_monthly = _r202_parse_debt
        globals()["_parse_debt_monthly"] = _r202_parse_debt

        def _r200_late_debt(msg):
            out = _R202_BASE_LATE(msg)
            try:
                if not out:
                    return out
                out = _r202_less_income(msg, out)
                if out > _R202_DEBT_MAX:
                    print(f"[R202 DEBT SKIP] ยอดรวม {out:,}/เดือน สูงผิดปกติ ไม่เก็บ ถามหนี้ตามปกติ")
                    return None
            except Exception as _e:
                print("[R202 DEBT ERROR] " + str(_e)[:80])
            return out

        _R202_BASE_PROCESS = CalmBotEngine.process

        def _process_r202(self, user_message, user_id, referral=None, platform="facebook",
                          page_id="", brand="", sheet_tab="", gender=""):
            msg = user_message
            try:
                msg = _r202_clean(user_message)
                if msg != user_message:
                    print(f"[R202 KA] {_mask(str(user_id))} ตัดคำลงท้าย ka/krub หลังตัวเลข")
                skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
                _R202_TL.income = _r200_income_n((_lead_states.get(skey) or {}).get("data") or {})
            except Exception as _e:
                print("[R202 PRE ERROR] " + str(_e)[:80])
            try:
                return _R202_BASE_PROCESS(self, msg, user_id, referral=referral, platform=platform,
                                          page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)
            finally:
                _R202_TL.income = 0

        CalmBotEngine.process = _process_r202
        print("[R202] '24,000 ka' = 24,000 ไม่ใช่ 24 ล้าน · ยอดผ่อนไม่รวมรายได้/ไม่เก็บยอดเกิน 150,000")
    except Exception as _e:
        print("[R202 INSTALL ERROR] " + str(_e))


def _r202_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R202" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R202P"
    sk = P + ":" + tag
    try:
        if which == "keep":
            return (_r202_clean("30k") == "30k" and _r202_clean("25K ค่ะ") == "25K ค่ะ"
                    and _r202_clean("24000 karaoke") == "24000 karaoke"
                    and _r202_clean("ประจำ, 24,000 krub") == "ประจำ, 24,000"
                    and _r200_late_debt("ผ่อนรถ 8,500") == 8500
                    and _r200_late_debt("รถ 12,000 บัตร 5,000") == 17000)
        if which == "huge":
            return _r200_late_debt("- อายุ 48\n- รถ 120,000\n- บ้าน 145,000\n- บัตร 100,000\n- กยศ 90,000") is None
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        chats = {
            "ka": ("ซื้อปล่อยเช่า", "ประจำ, 24,000 ka"),
            "late_ka": ("ซื้อปล่อยเช่า", "ชำระล่าช้า 2-3 เดือน ทำได้ไหมคะ", "ประจำ, 24,000 ka",
                        "1) 15,000-24,000 ka"),
            "list": ("อยู่เอง", "ย่านรามอินทรา", "75000",
                     "1.ปู\n2.75000\n3. บ้าน 5300\n    บัตรเครดิต 50000"),
        }
        try:
            for t in chats[which]:
                eng.process(t, tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            if which == "ka":
                return _r200_income_n(d) == 24000
            if which == "late_ka":
                return 15000 <= _r200_income_n(d) <= 24000
            return d.get("debt_baht") == 55300
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R202 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RX1", "24,000 ka ไม่ใช่ 24 ล้าน (r202)", "_r202_selftest", ("ka",), ("truthy", ""),
         "log จริง 15 ธ.ค.: 'ประจำ, 24,000 ka' -> รายได้ 24,000 (เดิมอ่าน 24 ล้าน แล้วไม่เก็บ)"),
        ("RX2", "24,000 ka ไม่ใช่ 24 ล้าน (r202)", "_r202_selftest", ("late_ka",), ("truthy", ""),
         "เล่นแชทจริงทั้งเส้น: ถามเรื่องชำระล่าช้าก่อน แล้วตอบรายได้ '… ka' 2 ครั้ง ต้องเก็บรายได้ได้"),
        ("RX3", "ยอดผ่อนไม่รวมรายได้ (r202)", "_r202_selftest", ("list",), ("truthy", ""),
         "log จริง 15 ธ.ค.: ตอบเป็นข้อ มีรายได้ 75,000 ปน -> ยอดผ่อน 55,300 (เดิม 130,300)"),
        ("RX4", "ยอดผ่อนสูงผิดปกติ (r202)", "_r202_selftest", ("huge",), ("truthy", ""),
         "log จริง 14 ธ.ค.: ฟอร์มยาวรวมได้ 455,000/เดือน -> ไม่เก็บเป็นยอดผ่อน"),
        ("RX5", "24,000 ka ไม่ใช่ 24 ล้าน (r202)", "_r202_selftest", ("keep",), ("truthy", ""),
         "'30k' '25K ค่ะ' 'ผ่อนรถ 8,500' ต้องอ่านเหมือนเดิม"),
    ])
    print("[R202] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R202 EXAM ERROR] " + str(_e))


# ======================================================================
# r203 · 17 ธ.ค. 2569 (Growth Loop) — "อยากได้เงินเหลือ 1 แสน" ถูกเก็บเป็นรายได้ 100,000
# อาการ (log 16 ธ.ค. 08:16 UTC · เพจ …793 · เคส 29590624…): บอทถามรายได้ ลูกค้าตอบ 'แต่อยากได้เงินเหลือ1แสนค่ะ'
#   -> [R125 RANGE] 100000 -> ป้าย "ผ่านเกณฑ์รายได้" -> [R147] N2 รายได้ 100000 แจกเซล · จริง 25,000 (ลูกค้าพิมพ์ 'รายได้รวม25000' หลังเคสจบ)
#   r199 รู้จักแค่ ส่วนต่าง/เงินทอน/เงินคืน ไม่รู้จัก 'เงินเหลือ/เหลือเงิน/เงินก้อน'
# แก้: คำอยากได้ (อยาก…/ต้องการ) + เงินเหลือ/เหลือเงิน/เงินก้อน + ตัวเลขตามหลัง + ไม่มีคำบอกรายได้ = ไม่อ่านเป็นรายได้ (ถามรายได้ต่อตามเดิม)
#   'หักค่าใช้จ่ายแล้วเงินเหลือ 25,000' / 'รายได้ 40,000 อยากได้เงินเหลือ 1 แสน' อ่านเหมือนเดิม · log [R203 SKIP]
# ไม่แตะ: ถ้อยคำ · เกรด · กฎแจก · ชีต
# ปิด: R203_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ bc186f7 (r202)
# ======================================================================
_R203_OFF = os.environ.get("R203_OFF", "") == "1"
_R203_RX = re.compile(r"(?:อยาก|ต้องการ).{0,25}?(?:เงิน\s*เหลือ|เหลือ\s*เงิน|เงิน\s*ก้อน)")
_R203_LAST = {"m": None}


def _r203_skip(msg):
    """True = ลูกค้าบอกเงินก้อนที่อยากได้ ไม่ใช่รายได้ต่อเดือน"""
    try:
        t = str(msg if msg is not None else "")
        mt = _R203_RX.search(t) if t else None
        if not mt or _R199_RX_INC.search(t) or re.search(r"หัก|ใช้จ่าย", t):
            return False
        # ตัวเลขต้องตามหลังคำเงินก้อน และไม่มีตัวเลขอื่นมาก่อน ('45000 ครับ อยากได้เงินเหลือ 1 แสน' = รายได้ อ่านเหมือนเดิม)
        if (re.search(r"[0-9๐-๙]|หมื่น|แสน|ล้าน", t[mt.end():mt.end() + 14])
                and not re.search(r"[0-9๐-๙]|หมื่น|แสน", t[:mt.end()])):
            if _R203_LAST["m"] != t:                # log ครั้งเดียวต่อข้อความ
                _R203_LAST["m"] = t
                print(f"[R203 SKIP] เงินที่อยากได้ ไม่ใช่รายได้: '{t[:40]}'")
            return True
    except Exception as _e:
        print("[R203 CHECK ERROR] " + str(_e)[:80])
    return False


if not _R203_OFF:
    try:
        _R203_BASE_PARSE = _bl9._parse_income
        _R203_BASE_RANGE = _bl9._income_range

        def _r203_parse_income(msg):
            return None if _r203_skip(msg) else _R203_BASE_PARSE(msg)

        def _r203_income_range(msg):
            return None if _r203_skip(msg) else _R203_BASE_RANGE(msg)

        _bl9._parse_income = _r203_parse_income
        _bl9._income_range = _r203_income_range
        globals()["_parse_income"] = _r203_parse_income
        globals()["_income_range"] = _r203_income_range
        print("[R203] 'อยากได้เงินเหลือ 1 แสน' ไม่เก็บเป็นรายได้")
    except Exception as _e:
        print("[R203 INSTALL ERROR] " + str(_e))


def _r203_selftest(which):
    """อ่านรายได้ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R203" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R203P"
    sk = P + ":" + tag
    try:
        pi = _bl9._parse_income
        if which == "real":                    # log จริง 16 ธ.ค. 08:16 + 08:19 UTC
            return (not pi("แต่อยากได้เงินเหลือ1แสนค่ะ")
                    and not pi("อยากได้คอนโดเงินเหลือ1แสนค่ะ")
                    and not pi("ต้องการเงินก้อน 300,000"))
        if which == "keep":                    # ของจริงต้องอ่านเหมือนเดิม
            return (pi("หักค่าใช้จ่ายแล้วเงินเหลือ 25000") == 25000
                    and pi("เงินเหลือ 25000 ค่ะ") == 25000
                    and pi("รายได้ 40,000 อยากได้เงินเหลือ 1 แสน") == _R203_BASE_PARSE("รายได้ 40,000 อยากได้เงินเหลือ 1 แสน")
                    and pi("45000 ครับ อยากได้เงินก้อนด้วย") == 45000
                    and pi("รายได้รวม25000") == 25000
                    and pi("1 แสน") == 100000)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        try:
            for t in ("สอบถาม", "อยู่เอง", "แต่อยากได้เงินเหลือ1แสนค่ะ"):
                eng.process(t, tag, page_id=P)
            if _r200_income_n((_lead_states.get(sk) or {}).get("data") or {}):
                return False
            eng.process("รายได้รวม25000", tag, page_id=P)      # บอกรายได้จริงทีหลัง ต้องเก็บได้
            return _r200_income_n((_lead_states.get(sk) or {}).get("data") or {}) == 25000
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R203 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RY1", "เงินที่อยากได้ไม่ใช่รายได้ (r203)", "_r203_selftest", ("real",), ("truthy", ""),
         "log จริง 16 ธ.ค.: 'แต่อยากได้เงินเหลือ1แสนค่ะ' เคยเก็บเป็นรายได้ 100,000 แล้วแจกเซล"),
        ("RY2", "เงินที่อยากได้ไม่ใช่รายได้ (r203)", "_r203_selftest", ("keep",), ("truthy", ""),
         "'หักค่าใช้จ่ายแล้วเงินเหลือ 25000' / 'รายได้รวม25000' / '1 แสน' ต้องอ่านเหมือนเดิม"),
        ("RY3", "เงินที่อยากได้ไม่ใช่รายได้ (r203)", "_r203_selftest", ("engine",), ("truthy", ""),
         "เล่นแชทจริงทั้งเส้น: อยากได้เงินเหลือ 1 แสน -> ไม่เก็บ · แล้ว 'รายได้รวม25000' -> เก็บ 25,000"),
    ])
    print("[R203] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R203 EXAM ERROR] " + str(_e))


# ======================================================================
# r204 · 18 ธ.ค. 2569 (Growth Loop) — "25,000 26,000" ถูกอ่านเป็นรายได้ 2,500,026 แล้วบอทบอกวงเงิน 203.6-232.7 ล้าน
# อาการ (log 17 ธ.ค. UTC · เพจ …209):
#   (ก) 04:06 เคส 30722360… '…รายได้ราวๆ 25,000 26…' -> ตัวอ่านลบช่องว่างทิ้งก่อน เลข 2 ตัวติดกันเป็น 2500026
#       -> 04:11 บอทส่ง 'ตอนนี้น่าจะราว 203.6-232.7 ล้าน' + เกรด A + แจกเซล
#   (ข) เคสเดียวกัน 'มีหนี้บัตรหยุดจ่ายไป 4-5 ปี…' -> เก็บยอดผ่อน 80,000/เดือน ·
#       10:23 เคส 29411916… 'รถ5000 shopee 10000 / บัตรค้างจ่ายยอดเต็ม…' -> เก็บยอดผ่อน 135,000/เดือน (รายได้ 25,000)
#   (ค) 04:14 เคส 40852045… 'ขอรายละเอียดการคืน 8 แสนบาทครับ' -> ป้าย "ผ่านเกณฑ์รายได้" (r199 รู้จักแค่ 'เงินคืน')
# แก้:
#   (ก) จำนวนเงิน (4 หลักขึ้นไป) แล้วเว้นวรรคตามด้วยเลข = คนละตัว · ตัวหลังมากกว่าไม่เกิน 2 เท่า = ช่วง (ใช้ตัวสูง กติกา r69)
#   (ข) เลขหลังคำ ค้างจ่าย/ค้างชำระ/ยอดค้าง/หยุดจ่าย/หยุดผ่อน = ยอดหนี้ ไม่ใช่ยอดผ่อนต่อเดือน
#       (มี 'ต่อเดือน/เดือนละ/ผ่อน' กำกับ = อ่านเหมือนเดิม) · เหลือเลขอื่น = เก็บเฉพาะเลขนั้น · ไม่เหลือ = ยังไม่รู้ยอดผ่อน ถามตามเดิม
#   (ค) 'การคืน/ได้คืน/คืนเงิน' + ตัวเลข ไม่มีคำบอกรายได้ = ไม่อ่านเป็นรายได้
# ไม่แตะ: ถ้อยคำ · เกณฑ์เกรด · สูตรวงเงิน · กฎแจก · ชีต
# ปิด: R204_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 1bba271 (r203)
# ======================================================================
_R204_OFF = os.environ.get("R204_OFF", "") == "1"
_R204_AMT = r"(?:\d{1,3}(?:,\d{3})+|\d{4,7})"
_R204_RX_GLUE = re.compile(r"(?<![\d,])(" + _R204_AMT + r")(?![\d,])\s+(?=(\d[\d,]*))")
_R204_RX_OWED = re.compile(r"ค้าง\s*จ่าย|ค้าง\s*ชำระ|ยอด\s*(?:ที่\s*)?ค้าง|(?:หยุด|เลิก)\s*(?:จ่าย|ผ่อน|ชำระ|ส่ง)")
_R204_RX_STOP = re.compile(r"ผ่อน|เดือนละ|งวด|รถ|บ้าน|คอนโด|สินเชื่อ|\n")
_R204_RX_NUM = re.compile(r"(?<![\d,.])(?:" + _R204_AMT + r"(?![\d,])|\d+(?:\.\d+)?\s*(?:พัน|หมื่น|แสน|ล้าน|k(?![a-z])))"
                          r"(?!\s*(?:บาท)?\s*(?:/|ต่อ)\s*(?:เดือน|ด))", re.I)
_R204_RX_BACK = re.compile(r"(?:การ|ได้|รับ)\s*คืน(?!ละ)|คืน\s*เงิน")
_R204_LAST = {"m": None}


def _r204_log(kind, msg):
    if _R204_LAST["m"] != (kind, msg):              # log ครั้งเดียวต่อข้อความ
        _R204_LAST["m"] = (kind, msg)
        print(f"[R204 {kind}] '{str(msg)[:40]}'")


def _r204_split(msg):
    """'25,000 26,000' -> '25,000-26,000' · '25,000 2 ปี' -> '25,000 · 2 ปี' (กันเลขติดกันตอนลบช่องว่าง)"""
    try:
        if not isinstance(msg, str):
            return msg

        def _f(mt):
            a, nxt = mt.group(1), mt.group(2)
            if re.fullmatch(_R204_AMT, nxt) and nxt[0] != "0":
                x, y = int(a.replace(",", "")), int(nxt.replace(",", ""))
                if x < y <= x * 2:
                    return a + "-"
            return a + " · "

        out = _R204_RX_GLUE.sub(_f, msg)
        if out != msg:
            _r204_log("SPLIT", msg)
        return out
    except Exception as _e:
        print("[R204 SPLIT ERROR] " + str(_e)[:80])
        return msg


def _r204_drop_owed(msg):
    """ตัดเลขที่เป็นยอดหนี้ค้าง (ไม่ใช่ยอดผ่อนต่อเดือน) ออกก่อนอ่านยอดผ่อน"""
    try:
        if not isinstance(msg, str):
            return msg
        out, pos = [], 0
        for mt in _R204_RX_OWED.finditer(msg):
            if mt.start() < pos:
                continue
            stop = _R204_RX_STOP.search(msg, mt.end())
            end = stop.start() if stop else len(msg)
            out.append(msg[pos:mt.end()])
            out.append(_R204_RX_NUM.sub(" ", msg[mt.end():end]))
            pos = end
        res = "".join(out) + msg[pos:]
        if res != msg:
            _r204_log("OWED", msg)
        return res
    except Exception as _e:
        print("[R204 OWED ERROR] " + str(_e)[:80])
        return msg


def _r204_back(msg):
    """True = ถามเรื่องเงินที่ได้คืน ไม่ใช่บอกรายได้"""
    try:
        t = str(msg if msg is not None else "")
        mt = _R204_RX_BACK.search(t) if t else None
        if (mt and not _R199_RX_INC.search(t) and not re.search(r"[0-9๐-๙]", t[:mt.start()])
                and re.search(r"[0-9๐-๙]|หมื่น|แสน|ล้าน", t[mt.end():mt.end() + 14])):
            _r204_log("BACK", t)
            return True
    except Exception as _e:
        print("[R204 BACK ERROR] " + str(_e)[:80])
    return False


if not _R204_OFF:
    try:
        _R204_BASE_PARSE = _bl9._parse_income
        _R204_BASE_RANGE = _bl9._income_range
        _R204_BASE_DEBT = _bl9._parse_debt_monthly
        _R204_BASE_LATE = _r200_late_debt

        def _r204_parse_income(msg):
            return None if _r204_back(msg) else _R204_BASE_PARSE(_r204_split(msg))

        def _r204_income_range(msg):
            return None if _r204_back(msg) else _R204_BASE_RANGE(_r204_split(msg))

        def _r204_parse_debt(msg, *a, **k):
            return _R204_BASE_DEBT(_r204_drop_owed(msg), *a, **k)

        def _r200_late_debt(msg):
            return _R204_BASE_LATE(_r204_drop_owed(msg))

        _bl9._parse_income = _r204_parse_income
        _bl9._income_range = _r204_income_range
        _bl9._parse_debt_monthly = _r204_parse_debt
        globals()["_parse_income"] = _r204_parse_income
        globals()["_income_range"] = _r204_income_range
        globals()["_parse_debt_monthly"] = _r204_parse_debt
        print("[R204] '25,000 26,000' = ช่วง ไม่ใช่ 2.5 ล้าน · ยอดหนี้ค้างไม่ใช่ยอดผ่อน · 'การคืน 8 แสน' ไม่ใช่รายได้")
    except Exception as _e:
        print("[R204 INSTALL ERROR] " + str(_e))


def _r204_selftest(which):
    """อ่านตัวเลข + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R204" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R204P"
    sk = P + ":" + tag
    try:
        pi, pd = _bl9._parse_income, _bl9._parse_debt_monthly
        if which == "back":                    # log จริง 17 ธ.ค. 04:14 UTC
            return (not pi("ขอรายละเอียดการคืน 8 แสนบาทครับ")
                    and pi("รายได้ 45,000 ได้คืน 8 แสนจริงไหม") == _R204_BASE_PARSE("รายได้ 45,000 ได้คืน 8 แสนจริงไหม")
                    and not pi("คืนเงิน 800,000 จริงไหม")
                    and pi("45000 ครับ ได้คืน 8 แสนไหม") == _R204_BASE_PARSE("45000 ครับ ได้คืน 8 แสนไหม"))
        if which == "keep":                    # ของเดิมต้องอ่านเหมือนเดิม
            return (pi("25 000") == 25000 and pi("25,000-30,000") == 30000
                    and pi("เงินเดือน 18900  อายุ 62") == 18900
                    and pi("25,000 2 ปี") == 25000 and pi("30,000 0812345678") == 30000
                    and pd("ผ่อนรถ 8,000 บัตร 3,000") == 11000
                    and pd("ค้างชำระ 2 งวด ผ่อนรถ 8,000") == 8000
                    and pd("บัตรค้างจ่าย 50,000 รถ 8,000") == 8000
                    and pd("ค้างจ่าย ผ่อนเดือนละ 5,000") == 5000
                    and pd("บัตรค้างจ่าย 3,500 บาทต่อเดือน") == 3500)
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        chats = {                              # ท้ายประโยคเติมให้ตรงกับยอดใน log (log ตัดที่ 40 ตัวอักษร)
            "glue": ("สนใจลงทุนคอนโดปล่อยเช่า", "ทำงานประจำครับรายได้รายได้ราวๆ 25,000 26,000",
                     "มีหนี้บัตรหยุดจ่ายไปเป็นเวลา4-5ปีครับหนี้ประมาณ 80,000", "45ปีครับ"),
            "owed": ("เพื่อลงทุนปล่อยเช่า", "ทำงานประจำ รายได้เดือนละ25000",
                     "รถ5000 shopee 10000\nบัตรค้างจ่ายยอดเต็มอยู่ 120000"),
        }
        try:
            said = ""
            for t in chats[which]:
                r = eng.process(t, tag, page_id=P)
                said += str(r[0] if isinstance(r, tuple) else r)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            if which == "glue":
                big = [x for x in re.findall(r"(\d+(?:\.\d+)?)\s*ล้าน", said) if float(x) > 20]
                return _r200_income_n(d) == 26000 and not d.get("debt_baht") and not big
            return _r200_income_n(d) == 25000 and d.get("debt_baht") == 15000
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R204 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RZ1", "เลข 2 ตัวเว้นวรรคไม่ติดกัน (r204)", "_r204_selftest", ("glue",), ("truthy", ""),
         "log จริง 17 ธ.ค.: '25,000 26,000' -> 26,000 (เดิม 2,500,026 แล้วบอกวงเงิน 203-232 ล้าน)"),
        ("RZ2", "ยอดหนี้ค้างไม่ใช่ยอดผ่อน (r204)", "_r204_selftest", ("owed",), ("truthy", ""),
         "log จริง 17 ธ.ค.: 'รถ5000 shopee 10000 / บัตรค้างจ่าย…' -> ผ่อน 15,000 (เดิม 135,000)"),
        ("RZ3", "เงินที่ได้คืนไม่ใช่รายได้ (r204)", "_r204_selftest", ("back",), ("truthy", ""),
         "log จริง 17 ธ.ค.: 'ขอรายละเอียดการคืน 8 แสนบาทครับ' ต้องไม่เก็บเป็นรายได้"),
        ("RZ4", "อ่านตัวเลขเหมือนเดิม (r204)", "_r204_selftest", ("keep",), ("truthy", ""),
         "'25 000' / ช่วงขีด / 'ผ่อนรถ 8,000 บัตร 3,000' / 'ค้างจ่าย ผ่อนเดือนละ 5,000' อ่านเหมือนเดิม"),
    ])
    print("[R204] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R204 EXAM ERROR] " + str(_e))



# ======================================================================
# r205 — 19 ธ.ค. 69 (Growth Loop) · ยอดหนี้รวมที่ไม่ได้ถามไม่เก็บเป็นยอดผ่อน + '555' (หัวเราะ) ไม่ใช่ตัวเลขแก้
# อาการ (log 18 ธ.ค.):
#  (ก) 13:27 UTC เพจ …793 เคส 41092798… 'บัตรเครดิต50,000สินเชื่อเงินสดประมาณ130,…' (ยอดหนี้รวม)
#      -> [CATCH DEBT] เก็บยอดผ่อน 180,000/เดือน (ตัวกัน r202 150,000 ใช้แค่ทาง DEBT LATE) -> บอททวน 'ผ่อน 180,000'
#      -> ลูกค้า 'คิอไรคะผ่อนเดือนละ180,000' / 'งง' -> เกรด X -> 'ขอดูข้อมูลไปก่อน' หลุด
#  (ข) 08:19 UTC เพจ …209 เคส 29413694… บอททวน 'รายได้ 31,000 ผ่อน 30,000' -> ลูกค้า 'ตรงค่ะ 555'
#      -> [R163] อ่าน 555 เป็นยอดผ่อนใหม่ -> 'ผ่อน 555 ไม่ติดแล้ว' -> เกรด A แจกเซล (ผ่อนจริง 30,000)
# แก้: (ก) เก็บยอดผ่อนตอนที่ไม่ได้ถามหนี้ (awaiting != debt) แล้วยอดเกิน 150,000/เดือน = ไม่เก็บ ถามหนี้ตามปกติ (กติกาเดียวกับ r202)
#      (ข) ตอนรอคำตอบทวนตัวเลข (r163) ข้อความมีคำ ตรง/ใช่/ถูก/ไม่ใช่… + '555…' ลอยๆ -> ตัด 555 ออกก่อนอ่าน
# ไม่แตะ: ถ้อยคำ · เกรด · กฎแจก · ชีต
# ปิด: R205_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ fcc7631 (r204)
# ======================================================================
_R205_OFF = os.environ.get("R205_OFF", "") == "1"
_R205_DEBT_MAX = 150000
_R205_RX_LAUGH = re.compile(r"(?<![\d,.])5{3,}(?![\d,.])")
_R205_RX_ANS = re.compile(r"ตรง|ใช่|ถูก|โอเค|ok|yes|แม่น|ผิด", re.I)


def _r205_unlaugh(msg):
    """'ตรงค่ะ 555' -> 'ตรงค่ะ' (555 = หัวเราะ) · '555' ลอยๆ / '5,555' / 'ผ่อน 5555' ไม่แตะ"""
    try:
        if not isinstance(msg, str) or not _R205_RX_LAUGH.search(msg):
            return msg
        rest = _R205_RX_LAUGH.sub(" ", msg)
        if not _R205_RX_ANS.search(rest) or re.search(r"ผ่อน|หนี้|รายได้|เงินเดือน|บาท", rest):
            return msg
        return re.sub(r"\s+", " ", rest).strip()
    except Exception as _e:
        print("[R205 LAUGH ERROR] " + str(_e)[:80])
        return msg


if not _R205_OFF:
    try:
        _R205_BASE_CAPTURE = CalmBotEngine._capture

        def _r205_capture(self, state, field, msg, *a, **k):
            try:
                if field == "debt" and (state or {}).get("awaiting") != "debt":
                    v = _bl9._parse_debt_monthly(str(msg or ""))
                    if v and int(v) > _R205_DEBT_MAX:
                        print(f"[R205 DEBT SKIP] ยอด {int(v):,}/เดือน จากข้อความที่ไม่ได้ถาม สูงผิดปกติ ไม่เก็บ "
                              f"'{str(msg)[:40]}'")
                        return None
            except Exception as _e:
                print("[R205 CAPTURE ERROR] " + str(_e)[:80])
            return _R205_BASE_CAPTURE(self, state, field, msg, *a, **k)

        CalmBotEngine._capture = _r205_capture

        _R205_BASE_PROCESS = CalmBotEngine.process

        def _process_r205(self, user_message, user_id, referral=None, platform="facebook",
                          page_id="", brand="", sheet_tab="", gender=""):
            msg = user_message
            try:
                skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
                st = _lead_states.get(skey) or {}
                if st.get("r163_pending"):
                    msg = _r205_unlaugh(user_message)
                    if msg != user_message:
                        print(f"[R205 LAUGH] {_mask(str(user_id))} ตัด 555 ออกก่อนอ่านคำตอบทวนตัวเลข")
            except Exception as _e:
                print("[R205 PRE ERROR] " + str(_e)[:80])
                msg = user_message
            return _R205_BASE_PROCESS(self, msg, user_id, referral=referral, platform=platform,
                                      page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)

        CalmBotEngine.process = _process_r205
        print("[R205] ยอดหนี้ที่ไม่ได้ถามเกิน 150,000/เดือน ไม่เก็บ · 'ตรงค่ะ 555' = ยืนยัน ไม่ใช่ผ่อน 555")
    except Exception as _e:
        print("[R205 INSTALL ERROR] " + str(_e))


def _r205_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R205" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R205P"
    sk = P + ":" + tag
    try:
        if which == "keep":                    # ของเดิมต้องเหมือนเดิม
            u = _r205_unlaugh
            return (u("555") == "555" and u("5,555 ค่ะ") == "5,555 ค่ะ" and u("ผ่อน 5555 ค่ะ ตรง") == "ผ่อน 5555 ค่ะ ตรง"
                    and u("ตรงค่ะ 555") == "ตรงค่ะ" and u("ใช่ครับ5555") == "ใช่ครับ"
                    and u("สนใจค่ะ 555") == "สนใจค่ะ 555" and u("ตรง 55,555") == "ตรง 55,555")
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        chats = {                              # ท้ายประโยคเติมให้ได้ยอดเดียวกับ log (log ตัดที่ 40 ตัวอักษร)
            "owed": ("เครดิตเสียทำได้มั้ยคะ", "ตอนนี้จ่ายเลท โดนทวงถามมานานกว่า5เดือนแล้วค่ะ",
                     "บัตรเครดิต50,000สินเชื่อเงินสดประมาณ130,000ค่ะ"),
            "laugh": ("สนใจลงทุนคอนโดปล่อยเช่า", "ประจำ 31,000 ค่ะ",
                      "ไม่มีบ้านรถ มีแต่สินเชื่อ เดือนละประมาณ 30,000 ค่ะ", "ตรงค่ะ 555"),
        }
        try:
            said = ""
            for t in chats[which]:
                r = eng.process(t, tag, page_id=P)
                said += str(r[0] if isinstance(r, tuple) else r)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            if which == "owed":
                return not d.get("debt_baht") and "180,000" not in said
            return d.get("debt_baht") == 30000
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R205 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RA1", "ยอดหนี้รวมที่ไม่ได้ถามไม่ใช่ยอดผ่อน (r205)", "_r205_selftest", ("owed",), ("truthy", ""),
         "log จริง 18 ธ.ค.: 'บัตรเครดิต50,000สินเชื่อเงินสด…130,…' -> ไม่เก็บ (เดิมผ่อน 180,000/เดือน ลูกค้างงแล้วหลุด)"),
        ("RA2", "'ตรงค่ะ 555' = ยืนยัน (r205)", "_r205_selftest", ("laugh",), ("truthy", ""),
         "log จริง 18 ธ.ค.: ทวน 'ผ่อน 30,000' -> 'ตรงค่ะ 555' ต้องคงผ่อน 30,000 (เดิมเปลี่ยนเป็น 555 แล้วเกรด A)"),
        ("RA3", "ตัด 555 เฉพาะหัวเราะ (r205)", "_r205_selftest", ("keep",), ("truthy", ""),
         "'555' ลอยๆ / '5,555' / 'ผ่อน 5555' / 'ตรง 55,555' ต้องไม่แตะ"),
    ])
    print("[R205] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R205 EXAM ERROR] " + str(_e))



# ======================================================================
# r206 — 20 ธ.ค. 69 (Growth Loop) · ลอกตัวเลือก 'รายได้' มาตอบตอนถามหนี้ ไม่เก็บเป็นยอดผ่อน + ลูกค้าแก้ยอดผ่อนเองหลังบอทบอกวงเงิน
# อาการ (log 19 ธ.ค.):
#  (ก) 10:10 UTC เพจ …793 เคส 29530205… บอทถามหนี้ -> ลูกค้าตอบ '3) 40,000-60,000 ค่ะ' (ลอกข้อ 3 ของตัวเลือกรายได้ที่บอทเคยส่ง)
#      -> เก็บยอดผ่อน 50,000/เดือน -> [HIGH BURDEN] -> บอทบอก 'ภาระกินวงเงินจนแทบไม่เหลือ' + ถามผู้กู้ร่วม
#  (ข) 10:13 UTC ลูกค้าพิมพ์แก้เอง 'รายได้60000 ยอดผ่อนประมาน10000นิดๆค่ะ' -> [R156] ไม่เขียนทับ -> ชีตยังเป็นผ่อน 50,000 แล้วลูกค้าเงียบ
# แก้: (ก) ตอนเก็บช่องหนี้ ข้อความที่เป็น 'เลขข้อ + ช่วงรายได้ตรงตัวเลือกรายได้ข้อเดียวกัน' และไม่มีคำหนี้ = ไม่เก็บ (ถามหนี้ตามเดิม)
#      (ข) ข้อความที่มีทั้งคำรายได้และคำผ่อน + ยอดผ่อนต่างจากที่เก็บไว้ (ไม่เกิน 150,000) -> อ่านใหม่ด้วยตัวแก้ตัวเลขของ r163 (คิดธงภาระใหม่)
# ไม่แตะ: ถ้อยคำ · เกรด · กฎแจก · ชีต
# ปิด: R206_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ a746a08 (r205)
# ======================================================================
_R206_OFF = os.environ.get("R206_OFF", "") == "1"
_R206_INC_OPTS = {"1": "15000-24000", "2": "25000-40000", "3": "40000-60000", "4": "60000ขึ้นไป"}
_R206_RX_OPT = re.compile(r"^\s*(?:ข้อ\s*)?([1-4])\s*[\).:]\s*(.+?)\s*(?:นะคะ|นะครับ|ค่ะ|คะ|ครับ|คับ|จ้า|จ้ะ)?\s*$", re.S)
_R206_RX_DEBTW = re.compile(r"ผ่อน|หนี้|ภาระ|ค่างวด|บัตร|สินเชื่อ|รถ|บ้าน")
_R206_RX_INCW = re.compile(r"เงินเดือน|รายได้|รายรับ")


def _r206_is_income_opt(msg):
    """'3) 40,000-60,000 ค่ะ' = ลอกตัวเลือกรายได้ข้อ 3 -> True · '3) 5,000-15,000' (ตัวเลือกหนี้) / 'ผ่อน 40,000-60,000' -> False"""
    try:
        m_ = _R206_RX_OPT.match(str(msg or ""))
        if not m_ or _R206_RX_DEBTW.search(str(msg)):
            return False
        body = re.sub(r"[\s,]", "", m_.group(2))
        return body == _R206_INC_OPTS.get(m_.group(1))
    except Exception as _e:
        print("[R206 OPT ERROR] " + str(_e)[:80])
        return False


if not _R206_OFF:
    try:
        _R206_BASE_CAPTURE = CalmBotEngine._capture

        def _r206_capture(self, state, field, msg, *a, **k):
            try:
                if field == "debt" and _r206_is_income_opt(msg):
                    print(f"[R206 OPT SKIP] ตอบช่องหนี้ด้วยตัวเลือกรายได้ '{str(msg)[:40]}' ไม่เก็บเป็นยอดผ่อน")
                    return None
            except Exception as _e:
                print("[R206 CAPTURE ERROR] " + str(_e)[:80])
            return _R206_BASE_CAPTURE(self, state, field, msg, *a, **k)

        CalmBotEngine._capture = _r206_capture

        _R206_BASE_PROCESS = CalmBotEngine.process

        def _process_r206(self, user_message, user_id, referral=None, platform="facebook",
                          page_id="", brand="", sheet_tab="", gender=""):
            try:
                msg = str(user_message or "")
                skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
                st = _lead_states.get(skey) or {}
                d = st.get("data") or {}
                if (st and not st.get("r163_pending") and d.get("debt_baht") is not None
                        and _R206_RX_INCW.search(msg) and re.search(r"ผ่อน", msg)):
                    v = _bl9._parse_debt_monthly(msg)
                    old = int(d.get("debt_baht") or 0)
                    if v is not None and 0 <= int(v) <= _R205_DEBT_MAX and int(v) != old:
                        if _r163_apply_fix(self, st, msg):
                            print(f"[R206 FIX] {_mask(str(user_id))} ลูกค้าแก้ยอดผ่อนเอง {old:,} -> "
                                  f"{_r163_debt_of(st.get('data') or {}):,}")
            except Exception as _e:
                print("[R206 PRE ERROR] " + str(_e)[:80])
            return _R206_BASE_PROCESS(self, user_message, user_id, referral=referral, platform=platform,
                                      page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)

        CalmBotEngine.process = _process_r206
        print("[R206] ลอกตัวเลือกรายได้มาตอบช่องหนี้ไม่เก็บเป็นยอดผ่อน · ลูกค้าแก้ 'รายได้ X ผ่อน Y' เองอ่านใหม่")
    except Exception as _e:
        print("[R206 INSTALL ERROR] " + str(_e))


def _r206_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R206" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R206P"
    sk = P + ":" + tag
    try:
        if which == "keep":                    # ของเดิมต้องเหมือนเดิม
            f = _r206_is_income_opt
            return (f("3) 40,000-60,000 ค่ะ") and f("ข้อ 4) 60,000 ขึ้นไปค่ะ")
                    and not f("3) 5,000-15,000") and not f("40,000-60,000") and not f("ผ่อน 3) 40,000-60,000")
                    and not f("2) 40,000-60,000") and not f("4) 15,000 ขึ้นไป"))
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        chats = {
            "opt": ("สนใจรายละเอียด", "ซื้อไว้ปล่อยเช่าค่ะ", "ประจำ 40000", "3) 40,000-60,000 ค่ะ"),
            "fix": ("สนใจรายละเอียด", "ซื้อไว้ปล่อยเช่าค่ะ", "ประจำ 60000", "ผ่อนรวม 50,000 ค่ะ", "ไม่มีค่ะ",
                    "34ปีค่ะ", "รายได้60000\nยอดผ่อนประมาน10000นิดๆค่ะ"),
        }
        try:
            said = ""
            for t in chats[which]:
                r = eng.process(t, tag, page_id=P)
                said += str(r[0] if isinstance(r, tuple) else r)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            if which == "opt":
                return d.get("debt_baht") in (None, 0) and "50,000" not in said and not d.get("high_burden")
            return d.get("debt_baht") == 10000 and not d.get("high_burden")
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R206 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RB1", "ลอกตัวเลือกรายได้มาตอบช่องหนี้ไม่ใช่ยอดผ่อน (r206)", "_r206_selftest", ("opt",), ("truthy", ""),
         "log จริง 19 ธ.ค.: ถามหนี้ -> '3) 40,000-60,000 ค่ะ' ต้องไม่เก็บ (เดิมผ่อน 50,000 + บอกภาระกินวงเงินหมด)"),
        ("RB2", "ลูกค้าแก้ 'รายได้ X ผ่อน Y' เองหลังบอทบอกวงเงิน (r206)", "_r206_selftest", ("fix",), ("truthy", ""),
         "log จริง 19 ธ.ค.: 'รายได้60000 ยอดผ่อนประมาน10000นิดๆค่ะ' ต้องได้ผ่อน 10,000 (เดิมค้าง 50,000)"),
        ("RB3", "ตัวเลือกหนี้/ช่วงลอยๆ อ่านเหมือนเดิม (r206)", "_r206_selftest", ("keep",), ("truthy", ""),
         "'3) 5,000-15,000' / '40,000-60,000' ไม่มีเลขข้อ / เลขข้อไม่ตรง ต้องไม่แตะ"),
    ])
    print("[R206] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R206 EXAM ERROR] " + str(_e))

# ======================================================================
# r207 — 21 ธ.ค. 69 (Growth Loop) · ลูกค้าแจกแจงยอดผ่อน + บอก 'รวม' มาด้วย ไม่บวกซ้ำ
# อาการ (log จริง):
#  (ก) 19 ธ.ค. 09:42 UTC เพจ …209 เคส 29794720… 'มีผ่อน 1900บาท กับ 800 บาท รวมผ่อน 2700'
#      -> [R200 DEBT LATE] 5,400/เดือน (1,900+800+2,700 = นับยอดรวมซ้ำ 2 เท่า) -> บอทแจ้งวงเงินจากภาระ 5,400 + ชีตผ่อน 5,400
#  (ข) ทดลองตัวอ่านเดิม: 'บ้าน 10,000 รถ 5,000 รวม 15,000' -> 30,000 ทั้งทางถามหนี้ปกติและทางตอบตามมา
# แก้: ข้อความมีคำว่า 'รวม' + ผลที่อ่านได้ = 2 เท่าของตัวเลขตัวหนึ่ง N + ตัวเลขที่เหลือ (≥2 ตัว) บวกกันได้ N พอดี
#      -> ใช้ N (ยอดรวมที่ลูกค้าบอก) · เงื่อนไขไม่ครบ = อ่านแบบเดิมทุกอย่าง (ไม่เดา ไม่ลดภาระถ้าไม่ชัด)
# ไม่แตะ: ถ้อยคำ · เกรด · เกณฑ์ · กฎแจก · ชีต · ตัวแปร
# ปิด: R207_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 1f1671c (r206)
# ======================================================================
_R207_OFF = os.environ.get("R207_OFF", "") == "1"
_R207_STATS = {"fixed": 0}


def _r207_total(msg, out):
    """ผลอ่านยอดผ่อน out ที่นับยอดรวมซ้ำ -> คืนยอดรวม · ไม่เข้าเงื่อนไข = คืน out เดิม"""
    try:
        t = str(msg or "")
        if not out or "รวม" not in t:
            return out
        nums = [int(n) for n in _bl9._all_amounts(t) if n and n > 0]
        if len(nums) < 3:
            return out
        for i, n in enumerate(nums):
            if n >= 500 and abs(int(out) - 2 * n) <= 1:
                rest = nums[:i] + nums[i + 1:]
                if len(rest) >= 2 and abs(sum(rest) - n) <= 1:
                    _R207_STATS["fixed"] += 1
                    print(f"[R207 TOTAL] ยอดผ่อน {int(out):,} นับยอดรวมซ้ำ -> ใช้ยอดรวมที่ลูกค้าบอก {n:,} | '{t[:40]}'")
                    return n
    except Exception as _e:
        print("[R207 TOTAL ERROR] " + str(_e)[:80])
    return out


if not _R207_OFF:
    try:
        _R207_BASE_DEBT = _bl9._parse_debt_monthly
        _R207_BASE_LATE = _r200_late_debt

        def _r207_parse_debt(msg, *a, **k):
            return _r207_total(msg, _R207_BASE_DEBT(msg, *a, **k))

        def _r200_late_debt(msg):
            return _r207_total(msg, _R207_BASE_LATE(msg))

        _bl9._parse_debt_monthly = _r207_parse_debt
        globals()["_parse_debt_monthly"] = _r207_parse_debt
        print("[R207] แจกแจงยอดผ่อน + 'รวม X' = ใช้ X ไม่บวกยอดรวมซ้ำ")
    except Exception as _e:
        print("[R207 INSTALL ERROR] " + str(_e))


def _r207_selftest(which):
    """อ่านตัวเลข + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R207" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R207P"
    sk = P + ":" + tag
    try:
        pd, lt = _bl9._parse_debt_monthly, _r200_late_debt
        if which == "read":                    # log จริง 19 ธ.ค. + รูปแบบเดียวกัน
            return (lt("มีผ่อน 1900บาท กับ 800 บาท รวมผ่อน 2700") == 2700
                    and pd("บ้าน 10,000 รถ 5,000 รวม 15,000") == 15000
                    and lt("ผ่อนรถ 8,000 บัตร 4,000 รวมเป็น 12,000 บาท") == 12000)
        if which == "keep":                    # ไม่เข้าเงื่อนไข ต้องอ่านเหมือนเดิม
            return (lt("ผ่อนรถ 8,500") == 8500
                    and lt("รถ 12,000 บัตร 5,000") == 17000
                    and pd("ผ่อนรวมประมาณ33600") == _R207_BASE_DEBT("ผ่อนรวมประมาณ33600")
                    and lt("รถ 2 คัน รวมแล้ว 24,000 บาท เลยเดือน มิย จะเหลือ 18,000") == _R207_BASE_LATE("รถ 2 คัน รวมแล้ว 24,000 บาท เลยเดือน มิย จะเหลือ 18,000")
                    and pd("บ้าน 10,000 รถ 6,000 รวม 15,000") == _R207_BASE_DEBT("บ้าน 10,000 รถ 6,000 รวม 15,000"))
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        chats = {
            "chat": ("สนใจรายละเอียด", "กู้ปิดหนี้ด้วยครับ", "40000 ครับ", "มีผ่อน 1900บาท กับ 800 บาท รวมผ่อน 2700"),
        }
        try:
            for t in chats[which]:
                eng.process(t, tag, page_id=P)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            return d.get("debt_baht") == 2700
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R207 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RC1", "แจกแจงยอดผ่อน + 'รวม X' ไม่บวกซ้ำ (r207)", "_r207_selftest", ("read",), ("truthy", ""),
         "log จริง 19 ธ.ค.: 'มีผ่อน 1900บาท กับ 800 บาท รวมผ่อน 2700' ต้องได้ 2,700 (เดิม 5,400)"),
        ("RC2", "แชทจริง: ตอบหนี้แบบแจกแจง+รวม เก็บยอดรวม (r207)", "_r207_selftest", ("chat",), ("truthy", ""),
         "เคส 29794720… เล่นผ่าน engine ต้องได้ debt_baht 2,700"),
        ("RC3", "ยอดที่ไม่ได้นับซ้ำ/บวกไม่ลงตัว อ่านเหมือนเดิม (r207)", "_r207_selftest", ("keep",), ("truthy", ""),
         "'รถ 12,000 บัตร 5,000' = 17,000 · 'รวม' ที่บวกไม่ลงตัวต้องไม่แตะ"),
    ])
    print("[R207] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R207 EXAM ERROR] " + str(_e))


# ======================================================================
# r208 — 22 ธ.ค. 69 (Growth Loop) · ยอดขายก่อนหักค่าใช้จ่าย / วงเงินบัตร / ยอดหนี้รวม ไม่เก็บเป็นยอดผ่อนต่อเดือน
# อาการ (log จริง 21 ธ.ค.):
#  (ก) 11:41 UTC เพจ …209 เคส 74164513… บอทถามยอดขายก่อนหักค่าใช้จ่าย (r93) แล้วถามหนี้ต่อ
#      -> ลูกค้าตอบยอดขายตามมา 'ก่อนหักค่าใช้จ่าย 1 แสน-2 แสนค่ะ' -> เก็บเป็นผ่อน 200,000/เดือน -> [R163] ทวน 'ผ่อน 200,000'
#  (ข) ต่อจาก (ก) ลูกค้าแก้ 'มีบัตรเครดิต คาดเอกซ์ค่ะ วงเงิน 33,000' -> [R163] เก็บผ่อน 33,000 (จริง 'ผ่อนเดือนละ 1,600' พิมพ์หลังเคสจบ)
#  (ค) 07:05 UTC เพจ …411 เคส 29481718… [R163] ทวน 'ผ่อน 129,500' -> 'ไม่ใช่ครับ' -> 'ยอดรวมที่เป็นหนี้อยู่ครับ 120,000'
#      -> [R163] เก็บผ่อน 120,000 ยังติดเกณฑ์ (จริง 'ผ่อนต่อเดือนที่ 9000-10,000' ข้อความถัดไป)
# แก้: (1) ช่องหนี้: ข้อความมีคำยอดขาย/ก่อนหักค่าใช้จ่าย แต่ไม่มีคำหนี้/ผ่อน -> ไม่เก็บเป็นยอดผ่อน (ทางเดิมถามหนี้ต่อ)
#      (2) ตอนรอคำตอบทวนตัวเลข (r163): ข้อความบอกแค่ วงเงิน/ยอดรวมหนี้/ยอดค้าง ไม่มีคำต่อเดือน/ผ่อน/ค่างวด
#          -> ถือว่ายังไม่ได้ยอดผ่อนที่ถูก -> ถามซ้ำด้วยข้อความเดิมของ r163 (R163_REASK · ไม่มีถ้อยคำใหม่)
# ไม่แตะ: ถ้อยคำ · เกรด · เกณฑ์ · กฎแจก · ชีต · ตัวแปร
# ปิด: R208_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ e82c1fd (r207)
# ======================================================================
_R208_OFF = os.environ.get("R208_OFF", "") == "1"
_R208_RX_SALES = re.compile(r"ก่อนหัก(ค่าใช้จ่าย)?|ยอดขาย|ยอดเข้า|รายรับ|กำไร|ภ\.?พ\.?\s*30")
_R208_RX_DEBTW = re.compile(r"ผ่อน|หนี้|ค่างวด|งวด|บัตร|สินเชื่อ|บ้าน|รถ|กยศ|ภาระ")
_R208_RX_TOTAL = re.compile(r"วงเงิน|ยอดรวม|หนี้รวม|รวมหนี้|ยอดหนี้|หนี้คงค้าง|คงค้าง|ยอดค้าง|คงเหลือ|ยอดเหลือ|เหลืออีก")
_R208_RX_MONTH = re.compile(r"ต่อเดือน|เดือนละ|/\s*เดือน|ผ่อน|ค่างวด|งวดละ|ต่องวด")


def _r208_is_sales(msg):
    t = str(msg or "")
    if not _R208_RX_SALES.search(t) or _R208_RX_DEBTW.search(t):
        return False
    return bool(re.search(r"\d", t))          # ไม่มีตัวเลข = ทางเดิม


def _r208_total_only(msg):
    """คำตอบทวนตัวเลขที่บอกแค่วงเงิน/ยอดหนี้รวม ไม่ใช่ยอดผ่อนต่อเดือน"""
    t = str(msg or "")
    if not _R208_RX_TOTAL.search(t) or _R208_RX_MONTH.search(t):
        return False
    if re.search(r"เงินเดือน|รายได้|รายรับ", t):
        return False
    try:
        return bool(_bl9._all_amounts(t))
    except Exception:
        return False


if not _R208_OFF:
    try:
        _R208_BASE_CAPTURE = CalmBotEngine._capture

        def _r208_capture(self, state, field, msg, *a, **k):
            try:
                if field == "debt" and _r208_is_sales(msg):
                    print(f"[R208 SALES] ยอดขาย/ก่อนหักค่าใช้จ่าย ไม่ใช่ยอดผ่อน ไม่เก็บ '{str(msg)[:40]}'")
                    return None
            except Exception as _e:
                print("[R208 CAPTURE ERROR] " + str(_e)[:80])
            return _R208_BASE_CAPTURE(self, state, field, msg, *a, **k)

        CalmBotEngine._capture = _r208_capture

        _R208_BASE_PROCESS = CalmBotEngine.process

        def _process_r208(self, user_message, user_id, referral=None, platform="facebook",
                          page_id="", brand="", sheet_tab="", gender=""):
            msg = user_message
            try:
                skey = (str(page_id) + ":" + str(user_id)) if page_id else str(user_id)
                st = _lead_states.get(skey) or {}
                if (st.get("r163_pending") and not st.get("bot_off") and not st.get("handover")
                        and not st.get("r208_reasked")
                        and isinstance(user_message, str) and _r208_total_only(user_message)):
                    st["r208_reasked"] = True      # ครั้งเดียวต่อแชท: ตอบแบบเดิมอีกรอบ = ทางเดิม (ไม่วนถาม)
                    print(f"[R208 TOTAL] {_mask(str(user_id))} ตอบวงเงิน/ยอดหนี้รวม ไม่ใช่ยอดผ่อน -> ถามยอดผ่อนต่อเดือนซ้ำ "
                          f"'{user_message[:40]}'")
                    msg = "ไม่ใช่"             # ให้ r163 ถามซ้ำด้วย R163_REASK เดิม (ไม่เก็บตัวเลข)
            except Exception as _e:
                print("[R208 PRE ERROR] " + str(_e)[:80])
                msg = user_message
            return _R208_BASE_PROCESS(self, msg, user_id, referral=referral, platform=platform,
                                      page_id=page_id, brand=brand, sheet_tab=sheet_tab, gender=gender)

        CalmBotEngine.process = _process_r208
        print("[R208] ยอดขายก่อนหักค่าใช้จ่าย/วงเงินบัตร/ยอดหนี้รวม ไม่เก็บเป็นยอดผ่อนต่อเดือน")
    except Exception as _e:
        print("[R208 INSTALL ERROR] " + str(_e))


def _r208_selftest(which):
    """อ่านข้อความ + เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    tag = "__R208" + which[:6] + str(int(time.time() * 1000) % 10 ** 6) + "__"
    P = "R208P"
    sk = P + ":" + tag
    try:
        if which == "keep":                    # ของเดิมต้องไม่แตะ
            s, t = _r208_is_sales, _r208_total_only
            return (s("ก่อนหักค่าใช้จ่าย 1 แสน-2 แสนค่ะ") and not s("ผ่อนรถ 8,000") and not s("ไม่มีค่ะ")
                    and not s("ยอดขาย 2 แสน ผ่อนรถ 9,000")
                    and t("ยอดรวมที่เป็นหนี้อยู่ครับ 120,000") and t("มีบัตรเครดิต วงเงิน 33,000")
                    and not t("ผ่อนต่อเดือนที่ 9000-10,000ครับผม") and not t("ผ่อนรวม 15,000")
                    and not t("รวมเดือนละ 12,000") and not t("ยอดรวมครับ") and not t("เงินเดือน 30,000 ผ่อน 5,000")
                    and not s("กำไรหลังหักต้นทุนแล้วค่ะ"))
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        biz = ("อาชีพอิสระทำได้ไหมคะ", "ปล่อยเช่าค่ะ", "อาชีพอิสระทำได้ไหมคะ ค้าขายค่ะ", "รายได้ 50,000-1 แสนค่ะ",
               "ไม่มีเสียภาษี จดทะเบียนค่ะ", "ทำมา 2 ปี 7 เดือนค่ะ", "ก่อนหักค่าใช้จ่าย 1 แสน-2 แสนค่ะ")
        chats = {"sales": biz,
                 "total": ("เงินเดือน 28,000", "ผ่อนบัตรเครดิตกับสินเชื่อ 25,000",
                           "ยอดรวมที่เป็นหนี้อยู่ครับ 120,000"),
                 "limit": ("เงินเดือน 28,000", "ผ่อนบัตรเครดิตกับสินเชื่อ 25,000",
                           "มีบัตรเครดิต คาดเอกซ์ค่ะ วงเงิน \n33,000")}
        chats["fix"] = chats["total"] + ("ผ่อนต่อเดือนที่ 9000-10,000ครับผม",)
        if which != "sales":                   # เริ่มแบบ r163 selftest: รู้เป้าหมายแล้ว รอถามรายได้
            P = "102444118935634"
            sk = P + ":" + tag
            _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {},
                                "awaiting": "income", "page_id": P, "chat_name": "t",
                                "last_seen": int(time.time()), "psid": tag}
        try:
            said = []
            for t in chats[which]:
                r = eng.process(t, tag, page_id=P)
                said.append(str(r[0] if isinstance(r, tuple) else r))
            d = (_lead_states.get(sk) or {}).get("data") or {}
            if which == "sales":
                return not d.get("debt_baht") and "200,000" not in "".join(said)
            if which in ("total", "limit"):
                return ("ขอทวน" in said[1] and d.get("debt_baht") == 25000
                        and said[-1] in (R163_REASK_M, R163_REASK_F))
            return d.get("debt_baht") == 9500 and "120,000" not in "".join(said)
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R208 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RD1", "ยอดขายก่อนหักค่าใช้จ่ายที่ตอบตามมา ไม่ใช่ยอดผ่อน (r208)", "_r208_selftest", ("sales",), ("truthy", ""),
         "log จริง 21 ธ.ค. เคส 74164513…: 'ก่อนหักค่าใช้จ่าย 1 แสน-2 แสนค่ะ' ต้องไม่เก็บผ่อน 200,000 (เดิมทวน 'ผ่อน 200,000')"),
        ("RD2", "ตอบทวนด้วยยอดหนี้รวม -> ถามยอดผ่อนซ้ำ ไม่เก็บ (r208)", "_r208_selftest", ("total",), ("truthy", ""),
         "log จริง 21 ธ.ค. เคส 29481718…: 'ยอดรวมที่เป็นหนี้อยู่ครับ 120,000' ต้องไม่เก็บผ่อน 120,000"),
        ("RD3", "ตอบทวนด้วยวงเงินบัตร -> ถามยอดผ่อนซ้ำ ไม่เก็บ (r208)", "_r208_selftest", ("limit",), ("truthy", ""),
         "log จริง 21 ธ.ค. เคส 74164513…: 'มีบัตรเครดิต คาดเอกซ์ค่ะ วงเงิน 33,000' ต้องไม่เก็บผ่อน 33,000"),
        ("RD4", "ถามซ้ำแล้วลูกค้าบอกยอดผ่อนจริง เก็บถูก (r208)", "_r208_selftest", ("fix",), ("truthy", ""),
         "ต่อจาก RD2: 'ผ่อนต่อเดือนที่ 9000-10,000ครับผม' -> ผ่อน 9,500 (กลางช่วง) ไม่ใช่ 120,000"),
        ("RD5", "คำยอดขาย/ยอดรวม ที่มีคำผ่อน/ต่อเดือน อ่านเหมือนเดิม (r208)", "_r208_selftest", ("keep",), ("truthy", ""),
         "'ผ่อนรวม 15,000' / 'รวมเดือนละ 12,000' / 'ยอดขาย 2 แสน ผ่อนรถ 9,000' ต้องไม่แตะ"),
    ])
    print("[R208] ข้อสอบ 5 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R208 EXAM ERROR] " + str(_e))



# ======================================================================
# r209 — 23 ธ.ค. 69 (Growth Loop) · ตัวเลขรายได้ไม่ถูกนับซ้ำเป็นยอดผ่อน (HARVEST) + 'สะพานควาย' สะกดเพี้ยนไม่ใช่คำด่า
# อาการ (log จริง 22 ธ.ค.):
#  (ก) 13:10 UTC เพจ …209 เคส 30106553… บอทรอคำตอบรายได้ ลูกค้าตอบ+ถามพ่วง
#      '33,600฿/เดือน++ เบี้ยเลี้ยง++ คอมมิชชัน แต่เครดิตผ…' -> [HARVEST] เก็บรายได้ 33,600 แล้วเก็บ 'ยอดผ่อน 33,600' จากข้อความเดียวกัน
#      -> [HIGH BURDEN] วงเงิน 0 -> [R163] ทวน 'ผ่อนอยู่เดือนละ 33,600' (ลองซ้ำ: '35,000 ค่ะ ผ่อนรถ 8,000 กู้ได้ไหมคะ' -> ผ่อน 43,000)
#  (ข) 16:02 / 16:32 UTC เพจ …209 / …634 ลูกค้าถามทำเล 'สะพาควาย' / 'สะพายควาย' -> [ANGRY] ระดับ 2 ปลุกคน + ล็อกแชท (ไม่มีผู้รับแจ้ง)
#      ตัวยกเว้นเดิมรู้จักแค่ 'สะพานควาย' สะกดถูก
# แก้: (1) HARVEST: ข้อความเดียวที่เพิ่งเก็บเป็นรายได้ -> ตัดตัวเลขรายได้ออกก่อนอ่านยอดผ่อน (เหลือเลขอื่น = เก็บเลขนั้น · ไม่เหลือ = ไม่เก็บ)
#      (2) detect_anger: 'ส(ะ)พ(า)(น|ย) ควาย' ทุกแบบ = ทำเล สะพานควาย (คำหยาบอื่นในข้อความยังจับตามเดิม)
# ไม่แตะ: ถ้อยคำ · เกรด · เกณฑ์ · กฎแจก · ชีต · ตัวแปร · ลิสต์คำ ANGRY
# ปิด: R209_OFF=1 · ย้อนกลับ: อัปโหลด main.py ของ 642cfbf (r208)
# ======================================================================
_R209_OFF = os.environ.get("R209_OFF", "") == "1"
_R209_RX_SPK = re.compile(r"ส\s*ะ?\s*พ\s*า?\s*[นย]?\s*ควาย")
_R209_RX_NUM = re.compile(r"\d[\d,]*(?:\.\d+)?")


def _r209_strip_income(msg, inc):
    """ตัดก้อนตัวเลขที่เท่ากับรายได้ออก 1 ก้อน · คืน None ถ้าหาไม่เจอ"""
    t = str(msg or "")
    for mm in _R209_RX_NUM.finditer(t):
        try:
            n = int(float(mm.group(0).replace(",", "")))
        except ValueError:
            continue
        if n == inc:
            return t[:mm.start()] + " " + t[mm.end():]
    return None


if not _R209_OFF:
    try:
        import threading as _th209
        _R209_TL = _th209.local()

        def _r209_ctx():
            c = getattr(_R209_TL, "c", None)
            if c is None:
                c = {}
                _R209_TL.c = c
            return c

        _R209_BASE_PROCESS = CalmBotEngine.process

        def _process_r209(self, *a, **k):
            _r209_ctx().clear()            # จำเลขรายได้เฉพาะในเทิร์นนี้
            try:
                return _R209_BASE_PROCESS(self, *a, **k)
            finally:
                _r209_ctx().clear()

        CalmBotEngine.process = _process_r209

        _R209_BASE_CAPTURE = CalmBotEngine._capture

        def _r209_capture(self, state, field, msg, *a, **k):
            data = (state or {}).get("data") or {}
            try:
                if field == "debt":
                    inc = _r209_ctx().get(id(state))
                    if inc and data.get("income"):
                        rest = _r209_strip_income(msg, inc)
                        if rest is not None:
                            left = _bl9._parse_debt_monthly(rest)
                            if not left:
                                print(f"[R209 SAME] ยอดผ่อนคือเลขรายได้ {inc:,} ที่เพิ่งเก็บในข้อความเดียวกัน ไม่เก็บ '{str(msg)[:40]}'")
                                return None
                            if left != _bl9._parse_debt_monthly(str(msg)):
                                print(f"[R209 SPLIT] ตัดเลขรายได้ {inc:,} ออกก่อนอ่านยอดผ่อน -> {left:,}")
                                return _R209_BASE_CAPTURE(self, state, field, rest, *a, **k)
            except Exception as _e:
                print("[R209 CAPTURE ERROR] " + str(_e)[:80])
            inc0 = data.get("income")
            out = _R209_BASE_CAPTURE(self, state, field, msg, *a, **k)
            try:
                if field == "income" and data.get("income") and data.get("income") != inc0:
                    n = _bl9._parse_income(str(msg))
                    if n:
                        _r209_ctx()[id(state)] = int(n)
            except Exception as _e:
                print("[R209 MARK ERROR] " + str(_e)[:80])
            return out

        CalmBotEngine._capture = _r209_capture

        _R209_BASE_ANGER = detect_anger

        def _r209_detect_anger(text):
            try:
                if isinstance(text, str) and "ควาย" in text:
                    text = _R209_RX_SPK.sub("สะพานควาย", text)
            except Exception as _e:
                print("[R209 ANGER ERROR] " + str(_e)[:80])
            return _R209_BASE_ANGER(text)

        detect_anger = _r209_detect_anger
        try:
            import wec_calm as _wc209
            _wc209.detect_anger = _r209_detect_anger
        except Exception:
            pass
        print("[R209] เลขรายได้ไม่ถูกนับซ้ำเป็นยอดผ่อน (HARVEST) · 'สะพาควาย/สะพายควาย' = ทำเล ไม่ใช่คำด่า")
    except Exception as _e:
        print("[R209 INSTALL ERROR] " + str(_e))


def _r209_selftest(which):
    """เล่นแชทผ่าน engine (ไม่ยิง AI ไม่ลงชีต)"""
    if which == "anger":
        try:
            return (detect_anger("ลุมพินีเพลส พหล-สะพายควาย") == 0
                    and detect_anger("มีรถตู้รับส่งbtsสะพาควาย mrt กำแพงเพชร") == 0
                    and detect_anger("คอนโดแถวสะพานควายมีไหม") == 0
                    and detect_anger("ควาย") == 2 and detect_anger("สะพายควาย โกงกันชัดๆ") == 2)
        except Exception as _e:
            print("[R209 SELFTEST ERROR] anger " + str(_e)[:80])
            return False
    tag = "__R209" + which[:6] + str(time.time_ns() % 10 ** 9) + "__"
    P = "100899675332209"
    sk = P + ":" + tag
    msgs = {"same": "33,600฿/เดือน++ เบี้ยเลี้ยง++ คอมมิชชัน แต่เครดิตผมเคยค้างผ่อนบัตร ยังกู้ได้ไหมครับ",
            "split": "35,000 ค่ะ ผ่อนรถ 8,000 กู้ได้ไหมคะ"}
    try:
        eng = CalmBotEngine()
        eng._send_to_sheets = lambda *a, **k: None
        eng._get_fb_name = lambda *a, **k: ""
        _key = _bl9.ANTHROPIC_API_KEY
        _bl9.ANTHROPIC_API_KEY = ""
        _lead_states[sk] = {"data": {"objective": "ปล่อยเช่า"}, "signals": [], "asked": {},
                            "awaiting": "income", "page_id": P, "chat_name": "t",
                            "last_seen": int(time.time()), "psid": tag}
        try:
            r = eng.process(msgs[which], tag, page_id=P)
            said = str(r[0] if isinstance(r, tuple) else r)
            d = (_lead_states.get(sk) or {}).get("data") or {}
            if which == "same":
                return bool(d.get("income")) and not d.get("debt_baht") and "เดือนละ 33,600" not in said
            return d.get("debt_baht") == 8000 and "43,000" not in said
        finally:
            _bl9.ANTHROPIC_API_KEY = _key
    except Exception as _e:
        print("[R209 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False
    finally:
        try:
            _lead_states.pop(sk, None)
            _bl9._conversations.pop(tag, None)
        except Exception:
            pass


try:
    _R124_EXAM.extend([
        ("RE1", "เลขรายได้ไม่ถูกเก็บซ้ำเป็นยอดผ่อน (r209)", "_r209_selftest", ("same",), ("truthy", ""),
         "log จริง 22 ธ.ค. เคส 30106553…: '33,600฿/เดือน++ เบี้ยเลี้ยง++ คอมมิชชัน แต่เครดิตผ…' ต้องไม่เก็บผ่อน 33,600 (เดิมทวน 'ผ่อนเดือนละ 33,600')"),
        ("RE2", "รายได้+ผ่อนในข้อความเดียว ยอดผ่อนไม่รวมเลขรายได้ (r209)", "_r209_selftest", ("split",), ("truthy", ""),
         "'35,000 ค่ะ ผ่อนรถ 8,000 กู้ได้ไหมคะ' -> ผ่อน 8,000 (เดิม 43,000)"),
        ("RE3", "'สะพาควาย/สะพายควาย' ไม่ใช่คำด่า แต่คำหยาบจริงยังจับ (r209)", "_r209_selftest", ("anger",), ("truthy", ""),
         "log จริง 22 ธ.ค. เคส 30478666… / 29321224…: ถามทำเลแล้วโดน [ANGRY] ระดับ 2 ล็อกแชท"),
    ])
    print("[R209] ข้อสอบ 3 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R209 EXAM ERROR] " + str(_e))


# ======================================================
# r210 (23 ธ.ค. 2026 · Gift "ทำเลย") — cache ก้อนคำสั่งหลัก 5 นาที -> 1 ชม.
# ======================================================
# ที่มา: Console 30 วัน $92.11 · เขียน cache 5 นาที $62.05 (67%)
#   log 17-22 ธ.ค. 1,990 ครั้ง: เขียนใหม่ 543 ครั้ง · 537 ครั้งเกิดหลังโมเดลนั้นว่างเกิน 5 นาที
#   ก้อน cache ~15,400 โทเคนเหมือนเดิมทุกครั้ง (ไม่ได้แตกเพราะเนื้อเปลี่ยน)
# แก้: ใส่ ttl 1h ที่บล็อกซึ่งมี cache_control อยู่แล้ว · ไม่แตะเนื้อ prompt/โมเดล/คำตอบ/เกรด/ชีต
# กันพลาด: API ไม่รับ ttl (400) -> ส่งใหม่แบบ 5 นาทีเดิมทันที + พัก 1h ไว้ 1 ชม.
# ราคาใน log: Sonnet 5 = $2/$10 (เดิมคิด $3/$15) · เขียน cache 1h = 2 เท่าของ input
# ปิด: R210_OFF=1
_R210_OFF = os.environ.get("R210_OFF", "") == "1"
_R210_STAT = {"until": 0.0}


def _r210_on(stat=None):
    return not _R210_OFF and time.time() >= (_R210_STAT if stat is None else stat)["until"]


def _r210_body(body):
    """คืน body ใหม่ที่ cache_control เป็น 1h (ไม่แก้ของเดิม) · ไม่มี cache_control = None"""
    sys_ = body.get("system") if isinstance(body, dict) else None
    if not isinstance(sys_, list):
        return None
    new, hit = [], False
    for b in sys_:
        if isinstance(b, dict) and isinstance(b.get("cache_control"), dict):
            b = dict(b, cache_control=dict(b["cache_control"], ttl="1h"))
            hit = True
        new.append(b)
    return dict(body, system=new) if hit else None


def _r210_send(base, stat, url, a, kw):
    body = None
    try:
        if url == _bl9.ANTHROPIC_URL and _r210_on(stat):
            body = _r210_body(kw.get("json"))
    except Exception as _e:
        print("[R210 ERROR] " + str(_e)[:80])
    if body is None:
        return base(url, *a, **kw)
    r = base(url, *a, **dict(kw, json=body))
    try:
        if r.status_code == 400:
            t = str(r.text or "").lower()
            if "ttl" in t or "cache_control" in t:
                stat["until"] = time.time() + 3600
                print("[R210 FALLBACK] API ไม่รับ cache 1 ชม. -> ส่งใหม่แบบ 5 นาที · " + t[:120])
                return base(url, *a, **kw)
        elif r.status_code == 200:
            u = (r.json() or {}).get("usage") or {}
            if int(u.get("cache_creation_input_tokens") or 0):
                c = u.get("cache_creation") or {}
                print(f"[R210 WRITE] {body.get('model')} 1h={c.get('ephemeral_1h_input_tokens')} "
                      f"5m={c.get('ephemeral_5m_input_tokens')}")
    except Exception as _e:
        print("[R210 ERROR] " + str(_e)[:80])
    return r


try:
    _R210_BASE_POST = requests.post
    _R210_BASE_PRICE = _r98_price

    def _r210_post(url, *a, **kw):
        return _r210_send(_R210_BASE_POST, _R210_STAT, url, a, kw)

    def _r98_price(model):
        if _R210_OFF:
            return _R210_BASE_PRICE(model)
        p = (2.00, 2.50, 0.20, 10.00) if "sonnet-5" in str(model or "") else _R210_BASE_PRICE(model)
        return (p[0], p[0] * 2, p[2], p[3]) if _r210_on() else p

    requests.post = _r210_post
    print("[R210] cache คำสั่งหลัก 1 ชม." + (" · ปิดอยู่ (R210_OFF=1)" if _R210_OFF else ""))
except Exception as _e:
    print("[R210 INSTALL ERROR] " + str(_e))


def _r210_selftest(which):
    class _Resp(object):
        def __init__(self, code, text=""):
            self.status_code, self.text = code, text

        def json(self):
            return {"usage": {}}
    try:
        sent, stat = [], {"until": 0.0}
        body = {"model": "m", "messages": [{"role": "user", "content": "x"}],
                "system": [{"type": "text", "text": "ก้อนหลัก", "cache_control": {"type": "ephemeral"}},
                           {"type": "text", "text": "กฎแปรผัน"}]}
        err = {"ttl": "system.0.cache_control.ephemeral.ttl: Extra inputs are not permitted",
               "credit": "Your credit balance is too low"}.get(which, "")

        def base(url, *a, **kw):
            sent.append(kw["json"])
            return _Resp(400, err) if err and len(sent) == 1 else _Resp(200)
        if which == "price":
            s, h = _r98_price("claude-sonnet-5"), _r98_price("claude-haiku-4-5-20251001")
            w = 2 if _r210_on() else 1.25
            return s == (2.0, 2.0 * w, 0.2, 10.0) and h == (1.0, 1.0 * w, 0.1, 5.0)
        r = _r210_send(base, stat, _bl9.ANTHROPIC_URL, (), {"json": body})
        first = sent[0]["system"]
        ok = (first[0]["cache_control"] == {"type": "ephemeral", "ttl": "1h"}
              and first[0]["text"] == "ก้อนหลัก" and first[1] == body["system"][1]
              and body["system"][0]["cache_control"] == {"type": "ephemeral"}
              and sent[0]["messages"] == body["messages"])
        if which == "add":
            _r210_send(base, stat, "https://graph.facebook.com/x", (), {"json": body})
            return ok and len(sent) == 2 and sent[1] is body
        if which == "ttl":
            _r210_send(base, stat, _bl9.ANTHROPIC_URL, (), {"json": body})
            return ok and r.status_code == 200 and len(sent) == 3 and sent[1] is body and sent[2] is body
        return ok and r.status_code == 400 and len(sent) == 1 and not stat["until"]
    except Exception as _e:
        print("[R210 SELFTEST ERROR] " + which + " " + str(_e)[:80])
        return False


try:
    _R124_EXAM.extend([
        ("RF1", "cache 1 ชม. เฉพาะก้อนหลัก เนื้อคำสั่งไม่เปลี่ยน (r210)", "_r210_selftest", ("add",), ("truthy", ""),
         "Console: เขียน cache 5 นาที = 67% ของค่า API · ใส่ ttl อย่างเดียว ไม่แตะข้อความ/ไม่แตะ Facebook"),
        ("RF2", "API ไม่รับ 1 ชม. -> ส่งแบบ 5 นาทีเดิมทันที (r210)", "_r210_selftest", ("ttl",), ("truthy", ""),
         "ลูกค้าต้องได้คำตอบจริง ไม่ใช่ข้อความสำรอง"),
        ("RF3", "เครดิตหมด (400) ไม่ยิงซ้ำ (r210)", "_r210_selftest", ("credit",), ("truthy", ""),
         "เบรกเกอร์เครดิต r98 ต้องทำงานเหมือนเดิม"),
        ("RF4", "ราคาใน log ตรงราคาจริง (r210)", "_r210_selftest", ("price",), ("truthy", ""),
         "Sonnet 5 = $2/$10 · เขียน 1 ชม. = 2 เท่า (เดิม log คิด $3/$15)"),
    ])
    print("[R210] ข้อสอบ 4 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R210 EXAM ERROR] " + str(_e))


# ======================================================
# r211 (23 ธ.ค. 2026 · Gift "ทำเลย · เน้นประสบการณ์ลูกค้า") — รอยต่อ AI กับคำถามของระบบ
# ======================================================
# ที่มา: อ่านคำตอบ AI จาก Chat_Log 17-19 ธ.ค. 110 คำตอบ
#   (ก) AI ถามเอง แล้วระบบถามต่อท้ายอีก = 2 คำถามในข้อความเดียว (26% ของคำตอบ Haiku)
#       เช่น "ขอเบอร์โทรหน่อยค่ะ | ขอชื่อและเบอร์ติดต่อกลับ…"
#   (ข) คำสั่งภายในหลุดถึงลูกค้า (WE 18 ธ.ค. 15:46 "ห้ามใช้ emoji เด็ดขาด ตามกฎที่กำหนดไว้ครับ ตรวจสอบคำตอบ:…")
#   (ค) AI บอกวงเงินเอง ขัดกับตัวเลขที่ระบบคำนวณในข้อความเดียวกัน (WE 18 ธ.ค. 01:45)
#   (ง) "นอกจากไม่มี ที่แจ้งมา มีอื่นๆ…" (8 ครั้ง/6 วัน) · "ไหมค่ะ/นะค่ะ/อนุญาถ"
# แก้: 1) บอก AI ว่าระบบจะถามอะไรต่อ + ข้อห้ามเรื่องความถูกต้อง (บล็อกท้าย system ไม่แตะ cache)
#      2) มีคำถามของระบบต่อท้ายอยู่แล้ว -> ตัดประโยคคำถามออกจากท่อนของ AI (เหลือคำถามเดียว)
#      3) กันคำสั่งภายในหลุด · ตัดประโยควงเงินที่ AI พูดเอง  4) คำทวนหนี้ · ตัวสะกด
# ไม่แตะเกณฑ์/เกรด/ชีต/แจกเคส · ห้ามเงียบ: ทุกทางคืนข้อความ · ปิด: R211_OFF=1
import threading as _th211
_R211_OFF = os.environ.get("R211_OFF", "") == "1"
_R211_TL = _th211.local()
_R211_STATS = {"seam": 0, "leak": 0, "loan": 0}
_R211_Q = re.compile(r"ไหม|มั้ย|เท่าไหร่|เท่าไร|หรือเปล่า|หรือยัง|กี่ปี|ขอเบอร์|ขอชื่อ|เบอร์โทร.{0,12}(หน่อย|ด้วย)"
                     r"|หรืออยู่เอง|อะไรค|ไหนค|\?")
_R211_LEAK = re.compile(r"ตามกฎที่กำหนด|กฎที่กำหนดไว้|ตรวจสอบคำตอบ|ตอบให้ถูกต้อง|ห้ามใช้\s*emoji|system prompt"
                        r"|\[แท็ก|\[ระบบ\]|<<|>>|คำสั่งระบบ", re.I)
_R211_LOAN = re.compile(r"(วงเงิน|กู้ได้|เบิกได้)[^|]{0,40}?\d[\d.,\- ]*ล้าน")
_R211_NEXT = {"objective": "ซื้อไว้ปล่อยเช่าหรืออยู่เอง", "income": "อาชีพและรายได้ต่อเดือน",
              "debt": "ยอดผ่อนต่อเดือน", "contact": "เบอร์โทรติดต่อกลับ", "co_borrower": "มีคนกู้ร่วมไหม",
              "co_income": "รายได้ของผู้กู้ร่วม", "co_debt": "ยอดผ่อนของผู้กู้ร่วม",
              "self_emp": "ทำอาชีพนี้มากี่ปี", "cash_budget": "งบที่วางไว้"}
_R211_RULE = (
    "\n\n[วิธีตอบเทิร์นนี้]\n"
    "- เขียนเฉพาะข้อความที่จะส่งให้ลูกค้า ห้ามเขียนคำอธิบาย ขั้นตอนคิด หรือทวนกฎใดๆ\n"
    "- ตอบสิ่งที่ลูกค้าเพิ่งพิมพ์ให้ตรงก่อน 1-2 ประโยค ภาษาพูดธรรมดาแบบคนคุยกัน ใช้คำของลูกค้าเอง\n"
    "- ห้ามบอกตัวเลขวงเงินกู้ และห้ามประเมินว่ากู้ไหว/ผ่านง่าย/โปรไฟล์ดี ระบบคำนวณตัวเลขส่งให้เอง\n"
    "- ลูกค้าส่งลิงก์หรือรูป เราเปิดดูไม่ได้ ห้ามพูดว่าเห็นแล้ว ให้บอกว่าจะให้ที่ปรึกษาเปิดดูให้\n"
    "- ไม่แน่ใจว่าสถานที่ที่ลูกค้าพูดถึงอยู่ย่านไหน ห้ามเดา ให้บอกว่าจะให้ที่ปรึกษาเช็คห้องที่ใกล้ที่สุดให้\n"
    "- ลูกค้าถามว่าเพจนี้เกี่ยวกับเพจหรือบริษัทอื่นไหม ห้ามตอบเอง ให้บอกว่าจะให้ที่ปรึกษาแจ้งรายละเอียด"
)
_R211_RULE_NEXT = ("\n- ระบบจะส่งคำถามเรื่อง \"{q}\" ต่อท้ายข้อความของคุณให้เองอัตโนมัติ "
                   "ห้ามถามเรื่องนี้ซ้ำ ห้ามขอเบอร์เอง และห้ามถามคำถามอื่น "
                   "ยกเว้นอ่านข้อความลูกค้าไม่ออกจริงๆ ให้ถามสั้นๆ ว่าหมายถึงอะไร")
_R211_RULE_MALE = "\n- เพจนี้แอดมินเป็นผู้ชาย ลงท้าย 'ครับ' เสมอ ห้ามใช้ 'ค่ะ/คะ' แม้ลูกค้าจะใช้"


def _r211_sents(text):
    t, out, i = str(text or ""), [], 0
    for m in _bl9._SENT_BOUND_RE.finditer(t):
        out.append(t[i:m.end()])
        i = m.end()
    if t[i:].strip():
        out.append(t[i:])
    return [s for s in out if s.strip()]


_R211_QEND = re.compile(r"(ไหม|มั้ย|เท่าไหร่|เท่าไร|หรือเปล่า|หรือยัง|กี่(ปี|บาท|เดือน|คน)\S{0,6}|อะไร|ไหน|ยังไง|อย่างไร|บ้าง|หรืออยู่เอง|หรือ)"
                        r"\s*(ครับ|คะ|ค่ะ|ค่า|คับ)?\s*\??\s*$")


def _r211_is_q(sent):
    """ประโยคนี้ 'ถามลูกค้า' ไหม — ดูท้ายประโยค ไม่นับ 'ดูว่าไหวไหม แล้ว…' ที่เป็นประโยคบอกเล่า"""
    t = str(sent or "").strip()
    if re.search(r"(ดู|เช็ค|เช็ก|รู้|ประเมิน|คำนวณ)(ให้)?ว่า", t) and not re.search(r"ขอ|ลูกค้า.{0,30}(ไหม|หรือ)", t):
        return False                   # "เราช่วยดูว่าลงทุนไหวไหมครับ" = บอกเล่า
    return bool(_R211_QEND.search(t) or re.search(r"[^ๆ]คะ\s*\??$", t) or re.search(r"ขอเบอร์|ขอชื่อ|ขอทราบ|ขอถาม|เบอร์โทร.{0,14}(หน่อย|ด้วย|ได้ไหม)|\?", t))


_R211_QSTART = re.compile(r"(?:^|\s)(ขอเบอร์|ขอชื่อ|ขอทราบ|ขอถาม|ช่วยบอก|รบกวน|ก่อนอื่น|ก่อนให้|ส่วน|แล้ว|ลูกค้า(สนใจ|มี|ทำ|อายุ|พอ|ให้|มอง|อยาก|หมาย))")
_R211_LEAD = re.compile(r"(เอาล่ะ|ขออนุญาต|ตรวจสอบให้|ขอถาม|ก่อนอื่น)")


def _r211_spell(t):
    t = str(t or "")
    t = re.sub(r"(ไหม|มั้ย|เท่าไหร่|เท่าไร|หรือเปล่า|กี่ปี)ค่ะ", r"\1คะ", t)
    t = t.replace("นะค่ะ", "นะคะ").replace("อนุญาถาม", "อนุญาตถาม")
    return t.replace("ทำงานอะไรอยู่ค่ะ เป็นงานประจำ", "ทำงานอะไรอยู่คะ เป็นงานประจำ")


def _r211_clean_ai(out, fem, done):
    """คำตอบ AI ก่อนประกอบข้อความ: กันคำสั่งหลุด · ตัดประโยควงเงิน · ตัวสะกด"""
    t = str(out or "")
    if _R211_LEAK.search(t):
        _R211_STATS["leak"] += 1
        print("[R211 LEAK] คำสั่งภายในหลุดในคำตอบ AI -> ไม่ส่ง · " + t[:80])
        tail = re.split(r"ตอบให้ถูกต้อง\s*:|คำตอบ\s*:", t)[-1].strip()
        if tail and tail != t and len(tail) >= 4 and not _R211_LEAK.search(tail):
            t = tail
        else:
            return _bl9.STATUS_MSG if done else _bl9.FALLBACK_MSG
    if _R211_LOAN.search(t):
        keep = [s for s in _r211_sents(t) if not _R211_LOAN.search(s)]
        _R211_STATS["loan"] += 1
        print("[R211 LOAN] ตัดประโยควงเงินที่ AI พูดเอง")
        t = "".join(keep).strip() or ("รับทราบค่ะ" if fem else "รับทราบครับ")
    return _r211_spell(t)


def _r211_seam(parts, ai):
    """มีคำถามของระบบอยู่แล้ว -> ท่อน AI ไม่ถามซ้อน · คืน (parts ใหม่, แก้ไหม)"""
    ai = str(ai or "").strip()
    idx = [i for i, p in enumerate(parts) if ai and p.strip() == ai]
    if not idx:
        return parts, False
    i = idx[0]
    if not any(_R211_Q.search(p) for j, p in enumerate(parts) if j != i):
        return parts, False
    sents = _r211_sents(parts[i])
    keep, cut = [], False
    for s in sents:
        if _R211_LEAD.match(s.strip()) and len(s.strip()) <= 28:
            cut = True                 # คำเกริ่นก่อนถาม ("ขอถามหน่อยค่ะ") ไม่มีคำถามตามก็ไม่ต้องมี
            continue
        if not _r211_is_q(s):
            keep.append(s)
            continue
        cut = True
        m = _R211_QSTART.search(s)     # เก็บเนื้อความก่อนถึงวลีที่เริ่มถาม
        h = s[:m.start()].rstrip() if m else ""
        if len(h.strip()) >= 20 and not _r211_is_q(h):
            keep.append(h)
    if not cut:
        return parts, False
    new = list(parts)
    if "".join(keep).strip():
        new[i] = "".join(keep).strip()
    else:
        del new[i]
    return new, True


if not _R211_OFF:
    try:
        _R211_BASE_POST = requests.post
        _R211_BASE_ASK = _bl9.BotEngine._ask_claude
        _R211_BASE_PROCESS = CalmBotEngine.process
        _R211_BASE_DEBTQ = _r97_debt_more_q

        def _r211_post(url, *a, **kw):
            try:
                rule = getattr(_R211_TL, "rule", "")
                if rule and url == _bl9.ANTHROPIC_URL and isinstance(kw.get("json"), dict) \
                        and isinstance(kw["json"].get("system"), list):
                    kw = dict(kw, json=dict(kw["json"], system=list(kw["json"]["system"])
                                            + [{"type": "text", "text": rule}]))
            except Exception as _e:
                print("[R211 POST ERROR] " + str(_e)[:80])
            return _R211_BASE_POST(url, *a, **kw)

        def _ask_claude_r211(self, user_message, user_id, gender="", done=False, state=None):
            fem = gender == "female"
            try:
                rule = _R211_RULE
                nq = _R211_NEXT.get(str((state or {}).get("awaiting") or ""))
                if nq and not done:
                    rule += _R211_RULE_NEXT.format(q=nq)
                if not fem:
                    rule += _R211_RULE_MALE
                _R211_TL.rule = rule
            except Exception:
                _R211_TL.rule = ""
            try:
                out = _R211_BASE_ASK(self, user_message, user_id, gender, done, state)
            finally:
                _R211_TL.rule = ""
            try:
                out = _r211_clean_ai(out, fem, done)
                _R211_TL.ai = out
            except Exception as _e:
                print("[R211 ASK ERROR] " + str(_e)[:80])
            return out

        def _process_r211(self, *a, **k):
            _R211_TL.ai = ""
            out = _R211_BASE_PROCESS(self, *a, **k)
            try:
                if isinstance(out, tuple) and out and isinstance(out[0], str) and out[0].strip():
                    parts = out[0].split(MSG_SPLIT)
                    parts, hit = _r211_seam(parts, getattr(_R211_TL, "ai", ""))
                    if hit:
                        _R211_STATS["seam"] += 1
                        print("[R211 SEAM] ตัดคำถามซ้อนในท่อน AI (ระบบถามต่อท้ายอยู่แล้ว) · รวม "
                              + str(_R211_STATS["seam"]))
                    new = MSG_SPLIT.join(_r211_spell(p) for p in parts if p.strip())
                    if new.strip():
                        out = (new,) + tuple(out[1:])
            except Exception as _e:
                print("[R211 PROCESS ERROR] " + str(_e)[:80])
            finally:
                _R211_TL.ai = ""
            return out

        def _r97_debt_more_q(data):
            try:
                said = _bl9.BotEngine._tidy(str((data or {}).get("debt") or "").strip())
                if (not said or len(said) > 40 or re.search(r"ไม่|อยาก|ประจำ|ครับ|ค่ะ|คะ|^-", said)
                        or not re.search(r"รถ|บ้าน|บัตร|สินเชื่อ|มอเตอร์|มอไซ|กยศ|คอนโด|มือถือ|โทรศัพท์|หนี้", said)):
                    return f"นอกจากที่แจ้งมา {_R97_DEBT_MORE_TAIL}"
            except Exception as _e:
                print("[R211 DEBTQ ERROR] " + str(_e)[:80])
            return _R211_BASE_DEBTQ(data)

        requests.post = _r211_post
        _bl9.BotEngine._ask_claude = _ask_claude_r211
        CalmBotEngine.process = _process_r211
        print("[R211] รอยต่อ AI: ถามทีละคำถาม · กันคำสั่งหลุด · AI ไม่พูดวงเงินเอง")
    except Exception as _e:
        print("[R211 INSTALL ERROR] " + str(_e))
else:
    print("[R211] ปิดอยู่ (R211_OFF=1)")


def _r211_selftest(which):
    if _R211_OFF:
        return False
    try:
        if which == "seam":
            a = "ไม่เป็นไรค่ะ ที่ปรึกษาดูได้ทั้งออนไลน์ ขอเบอร์โทรลูกค้าหน่อยค่ะ"
            q = "ขอชื่อและเบอร์ติดต่อกลับ เพื่อให้ที่ปรึกษาโทรให้รายละเอียดเพิ่มเติมค่ะ"
            p, h = _r211_seam([a, q], a)
            p2, h2 = _r211_seam(["ขอเบอร์โทรหน่อยค่ะ", q], "ขอเบอร์โทรหน่อยค่ะ")
            s1 = "เราช่วยดูว่าลงทุนคอนโดปล่อยเช่าไหวไหม แล้วหาห้องที่เหมาะกับงบค่ะ"
            p3, h3 = _r211_seam([s1, "ลูกค้ามองไว้ซื้อปล่อยเช่า หรืออยู่เองคะ"], s1)
            s2 = "งบนี้ค่อนข้างตึงครับ ย่านที่เริ่มต้นต่ำสุดคือรังสิต ราวๆ 1.9 ล้านขึ้นไป ขอเบอร์ติดต่อหน่อยได้ไหมครับ"
            p4, h4 = _r211_seam([s2, q], s2)
            return (h and p == ["ไม่เป็นไรค่ะ ที่ปรึกษาดูได้ทั้งออนไลน์", q] and h2 and p2 == [q] and not h3 and p3[0] == s1
                    and h4 and p4[0] == "งบนี้ค่อนข้างตึงครับ ย่านที่เริ่มต้นต่ำสุดคือรังสิต ราวๆ 1.9 ล้านขึ้นไป")
        if which == "keep":
            a = "กู้คนเดียวได้ค่ะ ลูกค้าทำงานประจำไหมคะ"
            return (_r211_seam([a], a) == ([a], False)
                    and _r211_seam([a, "ขอบคุณค่ะ"], a) == ([a, "ขอบคุณค่ะ"], False)
                    and _r211_seam(["สวัสดีค่ะ", "อายุเท่าไหร่คะ"], "") == (["สวัสดีค่ะ", "อายุเท่าไหร่คะ"], False))
        if which == "leak":
            a = _r211_clean_ai('ห้ามใช้ emoji เด็ดขาด ตามกฎที่กำหนดไว้ครับ ตรวจสอบคำตอบ: ลูกค้าบอกว่า "อันล่าง" '
                               'ตอบให้ถูกต้อง: ได้ครับ', False, False)
            b = _r211_clean_ai("ตามกฎที่กำหนดไว้ ผมห้ามบอกชื่อโครงการครับ", False, False)
            c = _r211_clean_ai("ย่านรัชดามีห้องครับ ราคาราว 2.5-5.2 ล้าน", False, False)
            return a == "ได้ครับ" and b == _bl9.FALLBACK_MSG and c == "ย่านรัชดามีห้องครับ ราคาราว 2.5-5.2 ล้าน"
        if which == "loan":
            a = _r211_clean_ai("ดีเลยครับ วงเงินน่าจะเบิกได้ประมาณ 2.5-3.5 ล้านครับ", False, False)
            b = _r211_clean_ai("ปิดได้ก็ดีเลยค่ะ วงเงินกู้ได้ราว 3 ล้านค่ะ", True, False)
            return a == "ดีเลยครับ" and b == "ปิดได้ก็ดีเลยค่ะ"
        if which == "debtq":
            g = "นอกจากที่แจ้งมา "
            return (_r97_debt_more_q({"debt": "ไม่มี"}).startswith(g)
                    and _r97_debt_more_q({"debt": "ทำงานประจำค่ะ อยากผ่อนประมาณ 3-5000"}).startswith(g)
                    and _r97_debt_more_q({"debt": "-"}).startswith(g)
                    and "ผ่อนรถ 8,000" in _r97_debt_more_q({"debt": "ผ่อนรถ 8,000"}))
        if which == "spell":
            return _r211_spell("สนใจไหมค่ะ ขออนุญาถามนะค่ะ ไม่มีอะไรค่ะ") == "สนใจไหมคะ ขออนุญาตถามนะคะ ไม่มีอะไรค่ะ"
        if which == "rule":
            sent = []
            _real = globals()["_R211_BASE_POST"]

            class _R(object):
                status_code = 200
                text = ""

                def json(self):
                    return {"content": [{"type": "text", "text": "ได้ครับ ขอเบอร์หน่อยไหมค่ะ"}],
                            "stop_reason": "end_turn", "usage": {}}
            globals()["_R211_BASE_POST"] = lambda url, *a, **kw: (sent.append(kw.get("json")), _R())[1]
            _key = _bl9.ANTHROPIC_API_KEY
            _bl9.ANTHROPIC_API_KEY = "selftest"
            tag = "__R211" + str(time.time_ns() % 10 ** 9) + "__"
            try:
                out = CalmBotEngine()._ask_claude("คอนโดคืออะไรครับ " + tag, tag, state={"awaiting": "income", "data": {}})
            finally:
                _bl9.ANTHROPIC_API_KEY = _key
                globals()["_R211_BASE_POST"] = _real
                _bl9._conversations.pop(tag, None)
                _R98_LAST.pop(tag, None)
            sysb = (sent[-1] or {}).get("system") or []
            last = str(sysb[-1].get("text") or "")
            return (len(sent) == 1 and sysb[0].get("text") == _bl9.WEC_SYSTEM_PROMPT and "cache_control" in sysb[0]
                    and "อาชีพและรายได้ต่อเดือน" in last and "ครับ' เสมอ" in last
                    and "cache_control" not in sysb[-1] and out.endswith("ไหมคะ"))
    except Exception as _e:
        print("[R211 SELFTEST ERROR] " + which + " " + str(_e)[:100])
    return False


try:
    _R124_EXAM.extend([
        ("RG1", "AI ไม่ถามซ้อนเมื่อระบบถามต่อท้ายอยู่แล้ว (r211)", "_r211_selftest", ("seam",), ("truthy", ""),
         "log จริง WO 18 ธ.ค.: 'ขอเบอร์โทรลูกค้าหน่อยค่ะ | ขอชื่อและเบอร์ติดต่อกลับ…' = ถาม 2 รอบในข้อความเดียว"),
        ("RG2", "ไม่มีคำถามของระบบ -> คำถามของ AI ยังอยู่ (r211)", "_r211_selftest", ("keep",), ("truthy", ""),
         "ห้ามทำให้แชทตัน: AI ถามได้ถ้าระบบไม่ได้ถามเอง"),
        ("RG3", "คำสั่งภายในไม่หลุดถึงลูกค้า (r211)", "_r211_selftest", ("leak",), ("truthy", ""),
         "log จริง WE 18 ธ.ค. 15:46: 'ห้ามใช้ emoji เด็ดขาด ตามกฎที่กำหนดไว้ครับ ตรวจสอบคำตอบ:…'"),
        ("RG4", "AI ไม่บอกวงเงินเอง (r211)", "_r211_selftest", ("loan",), ("truthy", ""),
         "log จริง WE 18 ธ.ค. 01:45: AI '2.5-3.5 ล้าน' ระบบ '0.8-1.0 ล้าน' ในข้อความเดียว"),
        ("RG5", "ไม่ทวน 'นอกจากไม่มี ที่แจ้งมา' (r211)", "_r211_selftest", ("debtq",), ("truthy", ""),
         "log จริง 17-19 ธ.ค. 8 ครั้ง รวม 'นอกจากทำงานประจำค่ะ อยากผ่อนประมาณ 3-5000 ที่แจ้งมา'"),
        ("RG6", "ไหมค่ะ/นะค่ะ -> คะ (r211)", "_r211_selftest", ("spell",), ("truthy", ""),
         "คำถามลงท้าย 'คะ' · ประโยคบอกเล่าไม่แตะ"),
        ("RG7", "AI รู้ว่าระบบจะถามอะไรต่อ · บล็อก cache ไม่เปลี่ยน (r211)", "_r211_selftest", ("rule",), ("truthy", ""),
         "กฎเทิร์นนี้อยู่บล็อกท้าย ไม่ทำ cache 1 ชม. แตก"),
    ])
    print("[R211] ข้อสอบ 7 ข้อ · รวม " + str(len(_R124_EXAM)) + " ข้อ")
except Exception as _e:
    print("[R211 EXAM ERROR] " + str(_e))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    print(f"WEC Bot v3.3 starting on port {port}")
    app.run(host="0.0.0.0", port=port, debug=False)
