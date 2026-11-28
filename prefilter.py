"""Deterministic local gate: keep obvious non-jobs out of the durable inbox."""
import re

_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")
_LETTERS = str.maketrans({"أ": "ا", "إ": "ا", "آ": "ا", "ة": "ه", "ى": "ي"})

HIRING = re.compile(r"مطلوب|وظيفه|وظيفة|وظائف|توظيف|شاغر|نبحث عن|نحتاج|hiring|vacan|job offer|open position", re.I)
ROLE = re.compile(r"صيدل|طبيب|اسنان|أسنان|ممرض|فني مختبر|مندوب|استقبال|سكرتار|dentist|pharmac|medical rep|nurse|receptionist|assistant|physician|doctor", re.I)
PAY_OR_APPLY = re.compile(r"راتب|أجر|اجر|مكافأه|خبره|دوام|تقديم|ارسل|سيرتك|cv|salary|pay|apply|resume|full.?time|part.?time", re.I)
CONTACT = re.compile(
    r"(?:(?:\+|00)?964[\s().-]*0?7[\s().-]?\d{9}|07\d{9})"
    r"|@[A-Za-z][A-Za-z0-9_]{4,31}"
    r"|(?:https?://)?(?:t\.me|telegram\.me)/[A-Za-z][A-Za-z0-9_]{3,31}"
    r"|(?:https?://)?wa\.me/\d+"
    r"|[\w.+-]+@[\w-]+\.[A-Za-z]{2,}|mailto:",
    re.I,
)
FORWARD_ONLY = re.compile(r"^(?:forwarded message|forwarded|فوروارد|اعاده توجيه|[\s\W_]*)+$", re.I)


def normalize(text: str) -> str:
    value = text.translate(_DIGITS).translate(_LETTERS)
    value = re.sub(r"[\u064b-\u065f\u0670\u0640]", "", value)
    return re.sub(r"\s+", " ", value).casefold()


def is_job_candidate(text: str | None) -> bool:
    """True only for posts with real hiring context, not chatter or reactions."""
    if not text or len(text.strip()) < 20:
        return False
    norm = normalize(text)
    if len(re.findall(r"[\w\u0600-\u06ff]", norm)) < 15 or FORWARD_ONLY.fullmatch(norm.strip()):
        return False
    hiring = bool(HIRING.search(norm))
    role = bool(ROLE.search(norm))
    pay_or_apply = bool(PAY_OR_APPLY.search(norm))
    contact = bool(CONTACT.search(text.translate(_DIGITS)))
    if hiring and (role or pay_or_apply or contact):
        return True
    return role and contact and (pay_or_apply or len(norm) >= 40)
