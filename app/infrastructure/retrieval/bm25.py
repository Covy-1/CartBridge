"""应用层 BM25：Unicode 词项、完整型号、汉字/假名二元词项。"""
from __future__ import annotations
from collections import Counter, defaultdict
from functools import lru_cache
import math
import re
import unicodedata

_CJK = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\u3040-\u30ff\u3005\U00020000-\U0002ffff]+")
_WORD = re.compile(r"[^\W_]+(?:[-_.][^\W_]+)*", re.UNICODE)


def terms(text: str) -> list[str]:
    # 统一全角型号与组合重音，同时保留语义不同的重音字母；不擅自音译。
    value = unicodedata.normalize("NFKC", text).casefold()
    tokens = _WORD.findall(_CJK.sub(" ", value))
    for segment in _CJK.findall(value):
        tokens.extend(segment[i:i+2] for i in range(len(segment)-1))
        if len(segment) == 1:
            tokens.append(segment)
    return tokens


def _subwords(words) -> list[str]:
    # 德语/荷兰语/瑞典语常把商品名写成复合词。字符字段仅辅助召回，
    # 数字及带连接符的型号不拆分，避免 WH-1000XM5 与其它型号靠片段混淆。
    return [word[i:i+3] for word in words if word.isalpha() and 5 <= len(word) <= 64
            for i in range(len(word)-2)]


@lru_cache(maxsize=8192)
def _document_terms(text, tokenizer):
    # 只缓存不可变正文派生的词项；库存/报价仍逐次读取权威数据。
    # tokenizer 也是键的一部分，离线消融使用旧分词器时不会串用缓存。
    words = tokenizer(text)
    return Counter(words), Counter(_subwords(words))


class _BM25Field:
    def __init__(self, documents: dict[str, Counter]):
        self.postings = defaultdict(list)
        self.lengths = {product_id: sum(words.values()) for product_id, words in documents.items()}
        self.average = max(sum(self.lengths.values()) / max(1, len(documents)), 1)
        for product_id, words in documents.items():
            for term, frequency in words.items():
                self.postings[term].append((product_id, frequency))

    def score(self, query_terms: set[str], *, k1: float, b: float) -> dict[str, float]:
        scores = defaultdict(float)
        for term in sorted(query_terms):
            postings = self.postings.get(term, ())
            idf = math.log(1 + (len(self.lengths) - len(postings) + .5) / (len(postings) + .5))
            for product_id, frequency in postings:
                length = self.lengths[product_id]
                scores[product_id] += idf * frequency * (k1 + 1) / (
                    frequency + k1 * (1 - b + b * length / self.average)
                )
        return scores


class BM25Index:
    """按商品 ID 建立词项倒排表，只对命中的商品计分。"""

    def __init__(self, documents: dict[str, str]):
        fields = {product_id: _document_terms(text, terms) for product_id, text in documents.items()}
        self._words = _BM25Field({product_id: field[0] for product_id, field in fields.items()})
        self._subwords = _BM25Field({product_id: field[1] for product_id, field in fields.items()})

    def rank(self, query: str, *, k1: float = 1.2, b: float = .75,
             subword_weight: float = .25) -> list[tuple[float, str]]:
        if not math.isfinite(subword_weight) or subword_weight < 0:
            raise ValueError("子词权重必须为有限非负数")
        query_words = set(terms(query))
        scores = self._words.score(query_words, k1=k1, b=b)
        if subword_weight:
            query_subwords = set(_subwords(query_words))
            # 归一化查询扩展数量，避免子词压过完整词项。
            scale = subword_weight / max(1, len(query_subwords) / max(1, len(query_words)))
            for product_id, score in self._subwords.score(query_subwords, k1=k1, b=b).items():
                scores[product_id] += scale * score
        return sorted(
            ((score, product_id) for product_id, score in scores.items() if score > 0),
            key=lambda pair: (-pair[0], pair[1]),
        )


def bm25_rank(query: str, products: list, *, k1: float = 1.2, b: float = .75,
              subword_weight: float = .25) -> list[tuple[float, object]]:
    by_id = {p.product_id: p for p in products}
    index = BM25Index({product_id: product.searchable_text() for product_id, product in by_id.items()})
    return [(score, by_id[product_id]) for score, product_id in index.rank(
        query, k1=k1, b=b, subword_weight=subword_weight,
    )]


def reciprocal_rank_fusion(*rankings: list, k: int = 60, weights=None) -> list:
    weights = tuple(weights) if weights is not None else (1.0,) * len(rankings)
    if (len(weights) != len(rankings) or not any(weights)
            or any(not math.isfinite(w) or w < 0 for w in weights)
            or type(k) is not int or k < 1):
        raise ValueError("融合权重须等长、有限、非负且至少一项大于零；k 须为正整数")
    scores, products = {}, {}
    for ranking, weight in zip(rankings, weights):
        if weight == 0:
            continue
        seen = set()
        for rank, (_, product) in enumerate(ranking, start=1):
            key = product.product_id
            if key in seen:
                continue
            seen.add(key)
            products[key] = product
            scores[key] = scores.get(key, 0) + weight/(k+rank)
    return [(scores[key], products[key]) for key in sorted(scores, key=lambda key: (-scores[key], key))]
