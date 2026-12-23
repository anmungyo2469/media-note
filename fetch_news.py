#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""열여덟의 미디어 노트 — 미디어과 대학 소식 자동 수집 스크립트 (news.json 만들기)

- 파이썬 표준 라이브러리만 사용합니다. (pip install 필요 없음)
- 외부 공개 RSS(Google News 한국어 검색 피드)에서 미디어학과·입시 관련 최신 기사를 모아
  이 파일과 같은 폴더의 news.json 에 {"updated_at": "...", "news": [...]} 형식으로 저장합니다.
- news.json 은 최대 18건을 최신순(발행일 내림차순·제목 오름차순)으로 유지합니다.
  이전 news.json 에 있던 기사와 합쳐 중복을 빼고, 새 기사가 없으면 파일을 바꾸지 않습니다.
- 수집에 실패해도 기존 news.json 을 그대로 둡니다. 기존 파일이 없으면 기본 큐레이션 5건으로 만듭니다.

사용법:  python3 fetch_news.py
"""

import hashlib
import html
import json
import os
import re
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

KST = timezone(timedelta(hours=9))
MAX_FETCH = 12      # 한 번 수집할 때 새로 가져오는 최대 기사 수
MAX_LOAD = 18       # news.json 에 남겨 두는 최대 기사 수
UA = 'Mozilla/5.0 (compatible; MediaNoteNews/1.0; +https://news.google.com/)'
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUT_PATH = os.path.join(BASE_DIR, 'news.json')

# 공개 Google News 한국어 RSS 검색 피드 (질의별 주제 이름을 함께 둔다)
FEEDS = [
    {
        'topic': '미디어커뮤니케이션학과·언론정보학과 대학 소식',
        'query': '미디어커뮤니케이션학과 OR 언론정보학과 OR 미디어학부 대학',
    },
    {
        'topic': '서울권 대학 미디어 입시·수시',
        'query': '서울권 대학 미디어 입시 수시',
    },
    {
        'topic': '미디어커뮤니케이션학과 입시',
        'query': '미디어커뮤니케이션학과 입시',
    },
    {
        'topic': '서울권 주요 대학 미디어학과',
        'query': '서울대 언론정보학과 OR 연세대 언론홍보영상학부 OR 고려대 미디어학부 OR 성균관대 미디어커뮤니케이션 OR 중앙대 미디어커뮤니케이션',
    },
]

# 외부 수집이 불가능할 때(또는 첫 수집 실패 시) 보여 줄 기본 큐레이션 기사 5건
CURATED_NEWS = [
    {
        'id': 'curated-snu-jonsi-2027',
        'title': '2027학년도 서울대 수시 언론정보학과 지역균형전형 신설',
        'source': '조선에듀',
        'date': '2026-07-02',
        'url': 'https://edu.chosun.com/site/data/html_dir/2026/07/02/2026070280060.html?rel=',
        'summary': '서울대가 2027학년도 수시모집에서 언론정보학과를 지역균형전형으로 새로 선발한다는 소식이에요. 미디어과 지원 전형을 짤 때 꼭 확인해 둘 변화.',
    },
    {
        'id': 'curated-media-dept-list-2027',
        'title': '미디어커뮤니케이션학과, 대학마다 다른 학과명과 2027 수시 인원·커리큘럼',
        'source': '에듀폴리오',
        'date': '2026-11-14',
        'url': 'https://www.edufolio.co.kr/teacher/admissions/naver-224476321663',
        'summary': "같은 '미디어' 학과도 대학마다 이름이 다르고, 2027학년도 수시 모집 인원과 커리큘럼도 어떻게 다른지 정리한 글.",
    },
    {
        'id': 'curated-media-compare-6',
        'title': '연세·고려·서강·성균관·중앙대 미디어·콘텐츠 6개 전공 교육과정 및 입시 비교',
        'source': '교육을 비추다',
        'date': '2026-11-15',
        'url': 'https://www.kyobit.com/news/articleView.html?idxno=8160',
        'summary': '주요 5개 대학의 미디어·콘텐츠 관련 6개 전공을 교육과정과 입시 기준으로 나란히 비교한 글.',
    },
    {
        'id': 'curated-media-popular-2nd',
        'title': "2027 수시 상위 15개대 인기 학과 2위 '미디어'… 한양대·중앙대·건국대·고려대 경쟁률",
        'source': '베리타스알파',
        'date': '2026-09-15',
        'url': 'https://www.veritas-a.com/news/articleView.html?idxno=628030',
        'summary': "2027학년도 수시에서 '미디어'가 상위 15개 대학 인기 학과 2위에 올랐다는 기사. 주요 대학 미디어 학과의 경쟁률 흐름을 볼 수 있어요.",
    },
    {
        'id': 'curated-media-jonghap-2026',
        'title': '2026 수도권 주요 대학 미디어학과 학종 입결·경쟁률 분석',
        'source': '에듀진',
        'date': '2026-06-18',
        'url': 'https://www.edujin.co.kr/news/articleView.html?idxno=53171',
        'summary': '수도권 주요 대학 미디어학과의 학생부종합전형 입결과 경쟁률을 분석한 자료.',
    },
]

_TAG_RE = re.compile(r'<[^>]+>')
_WS_RE = re.compile(r'\s+')
# 미디어과 지망생에게 관련 있는 기사만 고르기 위한 제목·요약 키워드
RELEVANT_WORDS = (
    '미디어', '언론', '방송', '영상', '콘텐츠', '커뮤니케이션', '신문', '광고',
    '기자', '유튜브', '숏폼', 'OTT', '드라마', '영화', '미컴', '저널리즘', '크리에이터', '언론정보',
)
NEWS_FIELDS = ('id', 'title', 'source', 'date', 'url', 'summary')


def _clean_text(s):
    s = html.unescape(html.unescape(s or ''))
    s = _TAG_RE.sub(' ', s)
    s = _WS_RE.sub(' ', s).strip()
    return s


def _parse_date(pub):
    try:
        dt = parsedate_to_datetime(pub)
        if dt is None:
            raise ValueError('no date')
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(KST).strftime('%Y-%m-%d')
    except Exception:
        return datetime.now(KST).strftime('%Y-%m-%d')


def _article_id(url, title):
    base = (url or '').split('?', 1)[0].strip()
    key = base or ('title:' + _WS_RE.sub(' ', (title or '').strip().lower()))
    return hashlib.sha1(key.encode('utf-8')).hexdigest()[:16]


def _fetch_feed(feed):
    url = ('https://news.google.com/rss/search?q='
           + urllib.parse.quote(feed['query'], safe='')
           + '&hl=ko&gl=KR&ceid=KR:ko')
    req = urllib.request.Request(url, headers={
        'User-Agent': UA,
        'Accept': 'application/rss+xml, application/xml;q=0.9, */*;q=0.8',
    })
    with urllib.request.urlopen(req, timeout=8) as resp:
        raw = resp.read(1024 * 1024)
    root = ET.fromstring(raw)
    out = []
    for item in root.findall('.//item'):
        title = _clean_text(item.findtext('title'))
        if not title:
            continue
        source_raw = _clean_text(item.findtext('source'))
        if source_raw and title.endswith(' - ' + source_raw):
            title = title[: -(len(source_raw) + 3)].strip()
        elif not source_raw and ' - ' in title:
            head, tail = title.rsplit(' - ', 1)
            if 0 < len(tail) <= 24:
                title, source_raw = head.strip(), tail.strip()
        source = source_raw.split('|')[0].strip()
        for pref in ('https://', 'http://'):
            if source.startswith(pref):
                source = source[len(pref):]
        if source.startswith('www.'):
            source = source[4:]
        source = source.strip('/') or source_raw
        link = (item.findtext('link') or '').strip()
        if not link.startswith('http'):
            continue
        date_s = _parse_date(item.findtext('pubDate') or '')
        desc = _clean_text(item.findtext('description'))
        summary = ''
        if desc:
            extra = desc.replace(title, ' ').replace(source, ' ').strip(' -|·,')
            extra = _WS_RE.sub(' ', extra).strip()
            if len(extra) >= 20:
                summary = extra[:160] + ('…' if len(extra) > 160 else '')
        if not summary:
            who = source or '언론 보도'
            summary = '%s에서 전한 %s 관련 최신 기사예요. 원문에서 자세한 내용을 확인해 보세요.' % (who, feed['topic'])
        out.append({
            'id': _article_id(link, title),
            'title': title[:200],
            'source': (source or '뉴스')[:60],
            'date': date_s,
            'url': link[:600],
            'summary': summary[:220],
        })
    return out


def _sorted_news(items):
    """발행일 내림차순 + 제목 오름차순의 안정 정렬."""
    out = [dict(x) for x in items]
    out.sort(key=lambda a: str(a.get('title') or ''))
    out.sort(key=lambda a: str(a.get('date') or ''), reverse=True)
    return out


def _normalize_item(a):
    """news.json 에 넣을 필드만 골라 문자열로 다듬는다."""
    out = {}
    for k in NEWS_FIELDS:
        out[k] = str(a.get(k) or '').strip()
    return out


def _collect():
    """여러 피드를 동시에 받아 중복을 제거하고 관련 기사만 최신 12건 고른다."""
    items = []
    try:
        with ThreadPoolExecutor(max_workers=len(FEEDS)) as pool:
            futs = [pool.submit(_fetch_feed, f) for f in FEEDS]
            for fut in futs:
                try:
                    items.extend(fut.result(timeout=12) or [])
                except Exception as exc:
                    print('  · 피드 하나를 받지 못했어요: %s' % type(exc).__name__)
    except Exception as exc:
        print('  · 수집 중 오류: %s' % type(exc).__name__)
    dedup = {}
    for a in items:
        key = a.get('id')
        if key and key not in dedup:
            dedup[key] = a
    relevant = []
    for a in dedup.values():
        title = a.get('title') or ''
        if any(w in title for w in RELEVANT_WORDS):
            relevant.append(a)
    arts = _sorted_news(relevant)
    return [_normalize_item(a) for a in arts[:MAX_FETCH]]


def _load_existing():
    """기존 news.json 을 읽는다. 없거나 망가졌으면 (None, [])."""
    try:
        with open(OUT_PATH, 'r', encoding='utf-8') as f:
            data = json.load(f)
    except Exception:
        return None, []
    if not isinstance(data, dict) or not isinstance(data.get('news'), list):
        return None, []
    news = [_normalize_item(a) for a in data['news'] if isinstance(a, dict) and str(a.get('title') or '').strip()]
    return data, news


def _signature(items):
    return json.dumps([{k: a.get(k, '') for k in NEWS_FIELDS} for a in items], ensure_ascii=False, sort_keys=True)


def main():
    now = datetime.now(KST)
    old_data, existing = _load_existing()

    print('[열여덟의 미디어 노트] 뉴스 수집 시작 (%s)' % now.strftime('%Y-%m-%d %H:%M:%S KST'))
    fresh = _collect()
    print('  · 새로 받은 관련 기사: %d건' % len(fresh))

    if fresh:
        merged = {}
        for a in fresh + existing:
            key = a.get('id') or (a.get('url') or '') + '|' + a.get('title') or ''
            if key and key not in merged:
                merged[key] = a
        news = _sorted_news(merged.values())[:MAX_LOAD]
        source_label = 'Google News RSS'
    elif existing:
        print('  · 수집에 실패했지만 기존 news.json (%d건)을 그대로 둡니다.' % len(existing))
        return 0
    else:
        news = _sorted_news(CURATED_NEWS)[:MAX_LOAD]
        source_label = '기본 큐레이션'
        print('  · 수집에 실패했고 기존 news.json 도 없어 기본 큐레이션 %d건으로 만듭니다.' % len(news))

    if old_data is not None and _signature(news) == _signature(existing):
        print('  · news.json 변화 없음 — 파일을 그대로 둡니다. (%d건)' % len(news))
        return 0

    payload = {
        'updated_at': now.isoformat(timespec='seconds'),
        'news': news,
    }
    tmp = OUT_PATH + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write('\n')
    os.replace(tmp, OUT_PATH)
    print('  · news.json 저장 완료: %d건 (%s, updated_at %s)' % (len(news), source_label, payload['updated_at']))
    return 0


if __name__ == '__main__':
    sys.exit(main())
