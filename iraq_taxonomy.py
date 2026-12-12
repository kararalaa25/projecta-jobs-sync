"""Shared 18-governorate catalog and conservative role/location matching."""
import json,re
from pathlib import Path
CATALOG=json.loads((Path(__file__).parent/'config/iraq.json').read_text())
GOVERNORATES=CATALOG['governorates']
ROLE_IDS=tuple(r['id'] for r in CATALOG['roles'])
def normalize(value):
    return re.sub(r'\s+',' ',re.sub(r'[\u064b-\u065f\u0670\u0640]','',value).translate(str.maketrans({'أ':'ا','إ':'ا','آ':'ا','ة':'ه','ى':'ي','_':' '})).casefold())
def employment_type(text):
    value=normalize(text)
    full=bool(re.search(r'دوام\s*كامل|full[\s-]*time',value))
    part=bool(re.search(r'دوام\s*جزئي|part[\s-]*time',value))
    if full or part:
        return None if full and part else 'Part-time' if part else 'Full-time'
    shifts=set()
    lead=r'(?<!\w)(?:و)?(?:ال|لل|بال|ب|ل)?'
    for name,pattern in (
        ('Evening',lead+r'دوام\s*(?:ال)?مسائي|'+lead+r'مناوبه?\s*(?:ال)?مسائيه?|'+lead+r'شفت\s*(?:ال)?مسائي|\bevening(?:\s+shift)?\b'),
        ('Day',lead+r'دوام\s*(?:ال)?صباحي|'+lead+r'مناوبه?\s*(?:ال)?صباحيه?|'+lead+r'شفت\s*(?:ال)?صباحي|\b(?:morning|day)\s+shift\b'),
        ('Night',lead+r'دوام\s*(?:ال)?ليلي|'+lead+r'مناوبه?\s*(?:ال)?ليليه?|'+lead+r'شفت\s*(?:ال)?ليلي|\bnight(?:\s+shift)?\b'),
        ('Shift',lead+r'شفت|'+lead+r'مناوبه?|\bshift\b'),
    ):
        if re.search(pattern,value):
            shifts.add(name)
    specific=shifts-{'Shift'}
    if len(specific)==1:
        return next(iter(specific))
    return next(iter(shifts)) if len(shifts)==1 else None
DISTRICTS=json.loads((Path(__file__).parent/'config/districts.json').read_text())
def district_locations(value):
    found=[]
    for governorate,names in DISTRICTS.items():
        for name in map(normalize,names):
            # "للمنصور" drops the alef of "ال".
            forms=re.escape(name)+('|لل'+re.escape(name[2:]) if name.startswith('ال') else '')
            match=re.search(r'(?<!\w)(?:و?ب|و)?(?:'+forms+r')(?!\w)',value)
            if match:found.append((match.start(),governorate));break
    return [g for _,g in sorted(found)]
def locations(text):
    # "جسر ديالى" is a Baghdad district, not Diyala governorate.
    value=normalize(text).replace('جسر ديالي','بغداد');found=[]
    for governorate in GOVERNORATES:
        positions=[]
        for alias in governorate['aliases']:
            for match in re.finditer(r'(?<!\w)(?:و?ب|و?في|و)?(?:ال)?'+re.escape(normalize(alias))+r'(?!\w)',value):
                prefix=value[max(0,match.start()-25):match.start()]
                # "حي ميسان" or "شارع الكوفه" names a neighbourhood, not the governorate.
                if re.search(r'(?<!\w)(?:حي|شارع)\s+$',prefix):continue
                explicit=bool(re.search(r'(?:الموقع|العنوان|المحافظه|مكان العمل|العمل في)\s*[:/\-]?\s*$',prefix))
                positions.append((not explicit,match.start()))
                break
        if positions:found.append((min(positions),governorate['id']))
    # A named governorate wins; a district only fills the gap.
    return [g for _,g in sorted(found)] or district_locations(value)
PATTERNS=json.loads((Path(__file__).parent/'config/job-role-rules.json').read_text())['patterns']
def classify_roles(text):
    value=normalize(text)
    # Consume assistants first so “مساعدة طبيب أسنان” does not become a dentist.
    assistant=re.compile(PATTERNS['Assistants & Techs'])
    spans=[m.span() for m in assistant.finditer(value)]
    found=[]
    for role,pattern in PATTERNS.items():
        matches=list(re.finditer(pattern,value))
        if role in ('Dentists','General Physicians'):matches=[m for m in matches if not any(start<=m.start()<end for start,end in spans)]
        if role in ('Dentists','General Physicians','Pharmacists'):matches=[m for m in matches if not re.search(r'(?:عياده|لعياده|خريج|خريجه|خريجي|شهاده|بكالوريوس|لزياره|زياره|التواصل مع|التعامل مع|للتعامل مع|مراجعه|تستهدف)\s*$',value[max(0,m.start()-45):m.start()])]
        if role in ('Dentists','General Physicians','Pharmacists') and re.search(PATTERNS['Medical Reps'],value):
            matches=[m for m in matches if not re.search(r'(?:خريج|خريجه|خريجي|شهاده|بكالوريوس)\s*$',value[max(0,m.start()-20):m.start()])]
            if re.search(r'للعمل\s*مندوب',value):matches=[]
        if role=='Assistants & Techs' and re.search(PATTERNS['Medical Reps'],value):
            matches=[m for m in matches if not re.fullmatch(r'مختبر(?:ات)?',m.group())]
        if matches:found.append((matches[0].start(),role))
    return [role for _,role in sorted(found)]
