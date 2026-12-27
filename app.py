from flask import Flask, render_template, jsonify, request, make_response
import yfinance as yf
import pandas as pd
import os
import json
import time
import subprocess
import gc
import ctypes
import re as _re

# Linux環境でPythonがOSにメモリを返却するためのヘルパー
try:
    _libc = ctypes.cdll.LoadLibrary('libc.so.6')
    def _malloc_trim():
        _libc.malloc_trim(0)
except Exception:
    def _malloc_trim():
        pass
import threading
import requests as http_requests
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import math as _math
from flask.json.provider import DefaultJSONProvider

def _sanitize_json(obj):
    """NaN/Inf を None に変換してJSONシリアライズ可能にする（numpy.float64対応）"""
    if isinstance(obj, dict):
        return {k: _sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_json(v) for v in obj]
    try:
        if _math.isnan(obj) or _math.isinf(obj):
            return None
    except (TypeError, ValueError):
        pass
    return obj

class _NaNSafeJSONProvider(DefaultJSONProvider):
    """全エンドポイントで NaN/Inf を自動的に null に変換するプロバイダー"""
    def dumps(self, obj, **kwargs):
        return super().dumps(_sanitize_json(obj), **kwargs)

app = Flask(__name__)
app.json_provider_class = _NaNSafeJSONProvider
app.json = _NaNSafeJSONProvider(app)

WATCHLIST_FILE    = 'watchlist.json'
METADATA_FILE     = 'metadata.json'
SCAN_LIST_FILE    = 'scan_list.json'
ORDERS_FILE       = 'orders.json'
DEFAULT_WATCHLIST = ['AAPL', 'NVDA', '7203', '1605']

# ── スキャン対象銘柄リスト & 名前辞書 ─────────────────────────────────────────
SCAN_STOCKS = [
    # 日本株
    '7203', '6758', '8306', '9984', '7974', '6861', '8035', '9433', '9432',
    '7751', '6954', '8766', '4661', '7267', '7201', '6752', '6902', '5401',
    '8411', '8316', '4568', '4523', '6367', '6301', '6326', '6501', '6503',
    '7741', '8801', '3382', '6920', '4502', '2914', '2802', '9022', '9020',
    '4519', '8604', '6702', '8002', '8031', '8058', '9843', '6098', '4755',
    '6645', '7832', '9766', '8267', '7550', '1605', '5020', '7309', '4578',
    '6178', '2413', '4704',
    # 米国株
    'AAPL', 'MSFT', 'NVDA', 'GOOGL', 'AMZN', 'META', 'TSLA', 'JPM', 'V',
    'JNJ', 'WMT', 'PG', 'MA', 'UNH', 'HD', 'CVX', 'LLY', 'ABBV', 'MRK',
    'KO', 'PEP', 'XOM', 'BAC', 'AVGO', 'COST', 'ORCL', 'CSCO', 'AMD',
    'CRM', 'DIS', 'NFLX',
]

STOCK_NAMES = {
    # 日本株（福証単独上場）
    '6076.F': 'アメイズ',
    # 日本株
    '7203': 'トヨタ自動車', '6758': 'ソニーグループ', '8306': '三菱UFJ FG',
    '9984': 'ソフトバンクグループ', '7974': '任天堂', '6861': 'キーエンス',
    '8035': '東京エレクトロン', '9433': 'KDDI', '9432': '日本電信電話(NTT)',
    '7751': 'キヤノン', '6954': 'ファナック', '8766': '東京海上HD',
    '4661': 'オリエンタルランド', '7267': 'ホンダ', '7201': '日産自動車',
    '6752': 'パナソニックHD', '6902': 'デンソー', '5401': '日本製鉄',
    '8411': 'みずほFG', '8316': '三井住友FG', '4568': '第一三共',
    '4523': 'エーザイ', '6367': 'ダイキン工業', '6301': 'コマツ',
    '6326': 'クボタ', '6501': '日立製作所', '6503': '三菱電機',
    '7741': 'HOYA', '8801': '三井不動産', '3382': 'セブン&アイHD',
    '6920': 'レーザーテック', '4502': '武田薬品工業', '2914': '日本たばこ産業',
    '2802': '味の素', '9022': 'JR東海', '9020': 'JR東日本',
    '4519': '中外製薬', '8604': '野村HD', '6702': '富士通',
    '8002': '丸紅', '8031': '三井物産', '8058': '三菱商事',
    '9843': 'ニトリHD', '6098': 'リクルートHD', '4755': '楽天グループ',
    '6645': 'オムロン', '7832': 'バンダイナムコHD', '9766': 'コナミグループ',
    '8267': 'イオン', '7550': 'ゼンショーHD', '1605': 'INPEX',
    '5020': 'ENEOSホールディングス', '7309': 'シマノ', '4578': '大塚HD',
    '6178': '日本郵政', '2413': 'エムスリー', '4704': 'トレンドマイクロ',
    # 米国株
    'AAPL': 'Apple', 'MSFT': 'Microsoft', 'NVDA': 'NVIDIA',
    'GOOGL': 'Alphabet (Google)', 'AMZN': 'Amazon', 'META': 'Meta',
    'TSLA': 'Tesla', 'JPM': 'JPMorgan Chase', 'V': 'Visa',
    'JNJ': 'Johnson & Johnson', 'WMT': 'Walmart', 'PG': 'Procter & Gamble',
    'MA': 'Mastercard', 'UNH': 'UnitedHealth', 'HD': 'Home Depot',
    'CVX': 'Chevron', 'LLY': 'Eli Lilly', 'ABBV': 'AbbVie',
    'MRK': 'Merck', 'KO': 'Coca-Cola', 'PEP': 'PepsiCo',
    'XOM': 'ExxonMobil', 'BAC': 'Bank of America', 'AVGO': 'Broadcom',
    'COST': 'Costco', 'ORCL': 'Oracle', 'CSCO': 'Cisco',
    'AMD': 'AMD', 'CRM': 'Salesforce', 'DIS': 'Disney', 'NFLX': 'Netflix',
}
SCAN_CACHE_TTL = 24 * 3600  # 24時間（月足MACDは日次で大きく変わらないため）

# ── 発掘スキャン対象 ─────────────────────────────────────────────────────────
# 日本株追加分（日経225 + 主要TOPIX）SCAN_STOCKSにない銘柄
JP_DISCOVERY_STOCKS = [
    # 重工業
    '7011', '7012', '7013', '6302', '6305', '6361', '6383', '6113',
    # 電子部品/半導体
    '6981', '6762', '6723', '6857', '6971', '6963', '6770', '4062',
    '6146', '6273', '6479', '6481', '6504', '6506', '6594', '7735',
    # 電機
    '6701', '6724', '6841', '6952', '6988',
    # 化学/素材
    '4063', '4188', '4183', '4042', '3402', '4005', '4021', '4061', '4091', '4208',
    '3407', '3436', '5201', '5333', '5411', '5802', '4631', '3105', '3401', '3861',
    # 精密機器
    '4901', '7733', '7731', '4543', '7762',
    # 食品/飲料/水産
    '2503', '2502', '2801', '2269', '4452', '2282', '1332', '2002',
    # 不動産
    '8830', '3231', '3289', '8802',
    # 金融/保険/証券
    '8750', '8725', '8308', '8354', '7186', '8309', '8601', '8630', '8697',
    # 海運
    '9101', '9104', '9107',
    # 自動車/タイヤ
    '5108', '7270', '7269', '6471', '5110', '8015', '7211', '7261', '7272', '5101',
    # 医薬品
    '4507', '4527', '4536', '4151',
    # IT/サービス/エンタメ
    '4307', '9613', '2432', '4689', '4324', '6460', '7951', '3659', '1721',
    # 小売
    '9983', '2651', '3099', '8233', '3048', '9831', '8252',
    # 商社
    '8001', '8053', '2768',
    # 建設
    '1801', '1802', '1803', '1812', '1928', '1925',
    # 交通/物流
    '9005', '9021', '9064', '9201', '9202',
    # エネルギー/公共
    '5019', '5631', '5803', '9503', '9531', '9501', '9532', '9735',
    # 非鉄金属
    '5713', '5801', '5714',
    # その他金融・消費者金融
    '8591', '8253', '7182',
    # 食品・飲料追加
    '2871', '2875', '2897', '2811', '2593',
    # 化学追加（日用品含む）
    '3405', '4182', '4004', '4911',
    # 機械・工作機械追加
    '6366', '6472', '6592', '6103', '6141', '6448',
    # 医薬品追加
    '4506', '4530',
    # 建設・セメント追加
    '1720', '1860', '5233',
    # 陸運追加（大手私鉄）
    '9048', '9044', '9041', '9042',
    # 倉庫・運輸
    '9301', '9302', '9303',
    # 水産追加
    '1333',
    # 小売追加
    '3086',
    # IT・テック成長株
    '4385', '3697', '6526', '6976',
    # 電機追加
    '6753',
    # 繊維
    '3591',
]

# 米国株追加分（S&P500主要）SCAN_STOCKSにない銘柄
US_DISCOVERY_STOCKS = [
    # テクノロジー
    'INTC', 'QCOM', 'TXN', 'MU', 'LRCX', 'AMAT', 'KLAC', 'ADI', 'MRVL', 'NXPI',
    'ADBE', 'NOW', 'INTU', 'ADSK', 'CDNS', 'SNPS', 'ANSS', 'FTNT', 'CTSH',
    'HPQ', 'HPE', 'NTAP', 'MSI', 'GLW', 'APH',
    'PYPL', 'UBER', 'PLTR', 'SNOW', 'DDOG', 'ABNB',
    # 金融
    'GS', 'MS', 'C', 'WFC', 'BLK', 'AXP', 'SCHW', 'USB',
    'CME', 'ICE', 'SPGI', 'MCO', 'AON', 'MMC', 'FI', 'FIS', 'GPN',
    'STT', 'BK', 'BX', 'KKR', 'AMP',
    # ヘルスケア
    'TMO', 'DHR', 'ISRG', 'MDT', 'BSX', 'SYK', 'ABT',
    'AMGN', 'GILD', 'BMY', 'PFE', 'REGN', 'VRTX',
    'ELV', 'HCA', 'CVS', 'CI', 'HUM', 'ZTS', 'BDX', 'IDXX', 'EW', 'RMD',
    # 一般消費財
    'NKE', 'SBUX', 'MCD', 'CMG', 'TGT', 'LOW', 'TJX',
    'BKNG', 'MAR', 'HLT', 'ROST', 'ORLY', 'AZO', 'DHI', 'LEN', 'YUM', 'DRI', 'GRMN',
    # 通信/メディア
    'T', 'VZ', 'TMUS', 'CMCSA', 'CHTR', 'EA', 'TTWO',
    # 生活必需品
    'MDLZ', 'PM', 'MO', 'CL', 'GIS', 'KMB', 'STZ', 'SYY', 'ADM',
    # 産業/防衛
    'CAT', 'DE', 'HON', 'ETN', 'GE', 'RTX', 'LMT', 'NOC', 'EMR',
    'UPS', 'FDX', 'UNP', 'NSC', 'CSX', 'PH', 'ITW', 'ADP', 'WM', 'RSG',
    'MMM', 'BA', 'FAST', 'CTAS', 'OTIS', 'CARR',
    # エネルギー
    'COP', 'SLB', 'PSX', 'EOG', 'OXY', 'VLO', 'MPC', 'KMI', 'WMB', 'DVN', 'HAL',
    # 素材
    'LIN', 'APD', 'ECL', 'SHW', 'NUE', 'FCX', 'PPG', 'NEM', 'DD', 'DOW',
    # 公共
    'NEE', 'DUK', 'SO', 'AEP', 'EXC', 'XEL', 'WEC',
    # 不動産
    'AMT', 'PLD', 'CCI', 'EQIX', 'PSA', 'DLR', 'WELL', 'SPG', 'O', 'VICI',
    # 自動車
    'F', 'GM',
    # クラウド・SaaS・セキュリティ
    'CRWD', 'ZS', 'OKTA', 'WDAY', 'VEEV', 'TEAM', 'NET', 'MDB', 'DOCU', 'TTD',
    # 半導体追加
    'MPWR', 'ON', 'SWKS', 'MCHP', 'WDC', 'STX',
    # ヘルスケア追加
    'MRNA', 'BIIB', 'DXCM', 'PODD', 'IQV', 'HOLX', 'ALGN', 'WAT', 'CRL',
    # 金融追加（地銀・保険）
    'MTB', 'FITB', 'RF', 'CFG', 'KEY', 'PRU', 'MET', 'AFL', 'TRV', 'ALL', 'CB',
    # 産業追加
    'GWW', 'JCI', 'ROK', 'SWK', 'IR', 'TT', 'LDOS', 'GNRC',
    # 一般消費財追加
    'LULU', 'ULTA', 'DECK', 'WSM', 'EBAY', 'ETSY', 'EXPE',
    # 生活必需品追加
    'KR', 'HSY', 'MKC', 'CHD', 'CLX', 'BG',
    # エネルギー追加
    'OVV', 'MRO', 'HES', 'APA', 'LNG', 'CTRA',
    # 素材追加
    'ALB', 'BALL', 'CF', 'MOS', 'IP',
    # 不動産追加
    'EXR', 'IRM', 'EQR', 'AVB', 'ARE', 'NNN',
    # 公共追加
    'D', 'ED', 'ETR', 'EIX', 'FE', 'PPL',
    # 通信・メディア追加
    'PARA', 'LYV', 'OMC',
    # 自動車追加
    'RACE', 'STLA',
]

JP_DISCOVERY_NAMES = {
    '7011': '三菱重工業', '7012': '川崎重工業', '7013': 'IHI',
    '6302': '住友重機械工業', '6305': '日立建機', '6361': '荏原製作所',
    '6383': 'ダイフク', '6113': 'アマダ',
    '6981': '村田製作所', '6762': 'TDK', '6723': 'ルネサスエレクトロニクス',
    '6857': 'アドバンテスト', '6971': '京セラ', '6963': 'ローム',
    '6770': 'アルプスアルパイン', '4062': 'イビデン',
    '6146': 'ディスコ', '6273': 'SMC', '6479': 'ミネベアミツミ',
    '6481': 'THK', '6504': '富士電機', '6506': '安川電機', '6594': 'ニデック', '7735': 'SCREEN HD',
    '6701': 'NEC', '6724': 'セイコーエプソン', '6841': '横河電機',
    '6952': 'カシオ計算機', '6988': '日東電工',
    '4063': '信越化学工業', '4188': '三菱ケミカルグループ', '4183': '三井化学',
    '4042': '東ソー', '3402': '東レ', '4005': '住友化学', '4021': '日産化学',
    '4061': 'デンカ', '4091': '日本酸素HD', '4208': 'UBE',
    '3407': '旭化成', '3436': 'SUMCO', '5201': 'AGC', '5333': '日本碍子',
    '5411': 'JFEホールディングス', '5802': '住友電気工業',
    '4631': 'DIC', '3105': '日清紡HD', '3401': '帝人', '3861': '王子HD',
    '4901': '富士フイルムHD', '7733': 'オリンパス', '7731': 'ニコン',
    '4543': 'テルモ', '7762': 'シチズン時計',
    '2503': 'キリンHD', '2502': 'アサヒグループHD', '2801': 'キッコーマン',
    '2269': '明治HD', '4452': '花王', '2282': '日本ハム',
    '1332': 'ニッスイ', '2002': '日清製粉グループ',
    '8830': '住友不動産', '3231': '野村不動産HD', '3289': '東急不動産HD', '8802': '三菱地所',
    '8750': '第一生命HD', '8725': 'MS&ADインシュアランス',
    '8308': 'りそなHD', '8354': 'ふくおかFG', '7186': 'コンコルディアFG',
    '8309': '三井住友トラストHD', '8601': '大和証券グループ',
    '8630': 'SOMPOホールディングス', '8697': '日本取引所グループ',
    '9101': '日本郵船', '9104': '商船三井', '9107': '川崎汽船',
    '5108': 'ブリヂストン', '7270': 'SUBARU', '7269': 'スズキ',
    '6471': 'NSK（日本精工）', '5110': '住友ゴム工業', '8015': '豊田通商',
    '7211': '三菱自動車工業', '7261': 'マツダ', '7272': 'ヤマハ発動機', '5101': '横浜ゴム',
    '4507': '塩野義製薬', '4527': 'ロート製薬', '4536': '参天製薬', '4151': '協和キリン',
    '4307': '野村総合研究所', '9613': 'NTTデータグループ',
    '2432': 'DeNA', '4689': 'LINEヤフー', '4324': '電通グループ',
    '6460': 'セガサミーHD', '7951': 'ヤマハ', '3659': 'ネクソン', '1721': 'コムシスHD',
    '9983': 'ファーストリテイリング', '2651': 'ローソン',
    '3099': '三越伊勢丹HD', '8233': '高島屋', '3048': 'ビックカメラ',
    '9831': 'ヤマダHD', '8252': '丸井グループ',
    '8001': '伊藤忠商事', '8053': '住友商事', '2768': '双日',
    '1801': '大成建設', '1802': '大林組', '1803': '清水建設',
    '1812': '鹿島建設', '1928': '積水ハウス', '1925': '大和ハウス工業',
    '9005': '東急', '9021': 'JR西日本', '9064': 'ヤマトHD',
    '9201': '日本航空（JAL）', '9202': 'ANAホールディングス',
    '5019': '出光興産', '5631': '日本製鋼所', '5803': 'フジクラ',
    '9503': '関西電力', '9531': '東京ガス', '9501': '東京電力HD',
    '9532': '大阪ガス', '9735': 'セコム',
    # 非鉄金属
    '5713': '住友金属鉱山', '5801': '古河電工', '5714': 'DOWAホールディングス',
    # その他金融
    '8591': 'オリックス', '8253': 'クレディセゾン', '7182': 'ゆうちょ銀行',
    # 食品・飲料追加
    '2871': 'ニチレイ', '2875': '東洋水産', '2897': '日清食品HD',
    '2811': 'カゴメ', '2593': '伊藤園',
    # 化学追加
    '3405': 'クラレ', '4182': '三菱ガス化学', '4004': 'レゾナック', '4911': '資生堂',
    # 機械追加
    '6366': '千代田化工建設', '6472': 'NTN', '6592': 'マブチモーター',
    '6103': 'オークマ', '6141': 'DMG森精機', '6448': 'ブラザー工業',
    # 医薬品追加
    '4506': '住友ファーマ', '4530': '久光製薬',
    # 建設追加
    '1720': '東急建設', '1860': '戸田建設', '5233': '太平洋セメント',
    # 陸運追加
    '9048': '名古屋鉄道', '9044': '南海電気鉄道',
    '9041': '近鉄グループHD', '9042': '阪急阪神HD',
    # 倉庫・運輸
    '9301': '三菱倉庫', '9302': '三井倉庫', '9303': '住友倉庫',
    # 水産追加
    '1333': 'マルハニチロ',
    # 小売追加
    '3086': 'J.フロントリテイリング',
    # IT・成長株
    '4385': 'メルカリ', '3697': 'SHIFT', '6526': 'ソシオネクスト', '6976': '太陽誘電',
    # 電機追加
    '6753': 'シャープ',
    # 繊維
    '3591': 'ワコールHD',
}

US_DISCOVERY_NAMES = {
    'INTC': 'Intel', 'QCOM': 'Qualcomm', 'TXN': 'Texas Instruments', 'MU': 'Micron',
    'LRCX': 'Lam Research', 'AMAT': 'Applied Materials', 'KLAC': 'KLA Corp',
    'ADI': 'Analog Devices', 'MRVL': 'Marvell Technology', 'NXPI': 'NXP Semiconductors',
    'ADBE': 'Adobe', 'NOW': 'ServiceNow', 'INTU': 'Intuit', 'ADSK': 'Autodesk',
    'CDNS': 'Cadence Design', 'SNPS': 'Synopsys', 'ANSS': 'Ansys',
    'FTNT': 'Fortinet', 'CTSH': 'Cognizant', 'HPQ': 'HP Inc', 'HPE': 'Hewlett Packard Enterprise',
    'NTAP': 'NetApp', 'MSI': 'Motorola Solutions', 'GLW': 'Corning', 'APH': 'Amphenol',
    'PYPL': 'PayPal', 'UBER': 'Uber', 'PLTR': 'Palantir', 'SNOW': 'Snowflake',
    'DDOG': 'Datadog', 'ABNB': 'Airbnb',
    'GS': 'Goldman Sachs', 'MS': 'Morgan Stanley', 'C': 'Citigroup',
    'WFC': 'Wells Fargo', 'BLK': 'BlackRock', 'AXP': 'American Express',
    'SCHW': 'Charles Schwab', 'USB': 'U.S. Bancorp',
    'CME': 'CME Group', 'ICE': 'Intercontinental Exchange', 'SPGI': 'S&P Global',
    'MCO': "Moody's", 'AON': 'Aon', 'MMC': 'Marsh McLennan',
    'FI': 'Fiserv', 'FIS': 'Fidelity National Info', 'GPN': 'Global Payments',
    'STT': 'State Street', 'BK': 'Bank of New York Mellon', 'BX': 'Blackstone',
    'KKR': 'KKR & Co', 'AMP': 'Ameriprise Financial',
    'TMO': 'Thermo Fisher', 'DHR': 'Danaher', 'ISRG': 'Intuitive Surgical',
    'MDT': 'Medtronic', 'BSX': 'Boston Scientific', 'SYK': 'Stryker', 'ABT': 'Abbott',
    'AMGN': 'Amgen', 'GILD': 'Gilead Sciences', 'BMY': 'Bristol-Myers Squibb',
    'PFE': 'Pfizer', 'REGN': 'Regeneron', 'VRTX': 'Vertex Pharmaceuticals',
    'ELV': 'Elevance Health', 'HCA': 'HCA Healthcare', 'CVS': 'CVS Health',
    'CI': 'Cigna', 'HUM': 'Humana', 'ZTS': 'Zoetis', 'BDX': 'Becton Dickinson',
    'IDXX': 'IDEXX Laboratories', 'EW': 'Edwards Lifesciences', 'RMD': 'ResMed',
    'NKE': 'Nike', 'SBUX': 'Starbucks', 'MCD': "McDonald's", 'CMG': 'Chipotle',
    'TGT': 'Target', 'LOW': "Lowe's", 'TJX': 'TJX Companies',
    'BKNG': 'Booking Holdings', 'MAR': 'Marriott', 'HLT': 'Hilton',
    'ROST': 'Ross Stores', 'ORLY': "O'Reilly Auto", 'AZO': 'AutoZone',
    'DHI': 'D.R. Horton', 'LEN': 'Lennar', 'YUM': 'Yum! Brands',
    'DRI': 'Darden Restaurants', 'GRMN': 'Garmin',
    'T': 'AT&T', 'VZ': 'Verizon', 'TMUS': 'T-Mobile', 'CMCSA': 'Comcast',
    'CHTR': 'Charter Communications', 'EA': 'Electronic Arts', 'TTWO': 'Take-Two Interactive',
    'MDLZ': 'Mondelez', 'PM': 'Philip Morris', 'MO': 'Altria',
    'CL': 'Colgate-Palmolive', 'GIS': 'General Mills', 'KMB': 'Kimberly-Clark',
    'STZ': 'Constellation Brands', 'SYY': 'Sysco', 'ADM': 'Archer-Daniels-Midland',
    'CAT': 'Caterpillar', 'DE': 'Deere & Co', 'HON': 'Honeywell',
    'ETN': 'Eaton', 'GE': 'GE Aerospace', 'RTX': 'RTX', 'LMT': 'Lockheed Martin',
    'NOC': 'Northrop Grumman', 'EMR': 'Emerson Electric',
    'UPS': 'UPS', 'FDX': 'FedEx', 'UNP': 'Union Pacific', 'NSC': 'Norfolk Southern',
    'CSX': 'CSX', 'PH': 'Parker Hannifin', 'ITW': 'Illinois Tool Works',
    'ADP': 'ADP', 'WM': 'Waste Management', 'RSG': 'Republic Services',
    'MMM': '3M', 'BA': 'Boeing', 'FAST': 'Fastenal', 'CTAS': 'Cintas',
    'OTIS': 'Otis Worldwide', 'CARR': 'Carrier Global',
    'COP': 'ConocoPhillips', 'SLB': 'SLB', 'PSX': 'Phillips 66',
    'EOG': 'EOG Resources', 'OXY': 'Occidental Petroleum', 'VLO': 'Valero Energy',
    'MPC': 'Marathon Petroleum', 'KMI': 'Kinder Morgan', 'WMB': 'Williams Companies',
    'DVN': 'Devon Energy', 'HAL': 'Halliburton',
    'LIN': 'Linde', 'APD': 'Air Products', 'ECL': 'Ecolab', 'SHW': 'Sherwin-Williams',
    'NUE': 'Nucor', 'FCX': 'Freeport-McMoRan', 'PPG': 'PPG Industries',
    'NEM': 'Newmont', 'DD': 'DuPont', 'DOW': 'Dow',
    'NEE': 'NextEra Energy', 'DUK': 'Duke Energy', 'SO': 'Southern Company',
    'AEP': 'American Electric Power', 'EXC': 'Exelon', 'XEL': 'Xcel Energy', 'WEC': 'WEC Energy',
    'AMT': 'American Tower', 'PLD': 'Prologis', 'CCI': 'Crown Castle',
    'EQIX': 'Equinix', 'PSA': 'Public Storage', 'DLR': 'Digital Realty',
    'WELL': 'Welltower', 'SPG': 'Simon Property', 'O': 'Realty Income',
    'VICI': 'VICI Properties',
    'F': 'Ford', 'GM': 'General Motors',
    # クラウド・SaaS・セキュリティ
    'CRWD': 'CrowdStrike', 'ZS': 'Zscaler', 'OKTA': 'Okta', 'WDAY': 'Workday',
    'VEEV': 'Veeva Systems', 'TEAM': 'Atlassian', 'NET': 'Cloudflare',
    'MDB': 'MongoDB', 'DOCU': 'DocuSign', 'TTD': 'The Trade Desk',
    # 半導体追加
    'MPWR': 'Monolithic Power', 'ON': 'ON Semiconductor', 'SWKS': 'Skyworks',
    'MCHP': 'Microchip Technology', 'WDC': 'Western Digital', 'STX': 'Seagate',
    # ヘルスケア追加
    'MRNA': 'Moderna', 'BIIB': 'Biogen', 'DXCM': 'DexCom', 'PODD': 'Insulet',
    'IQV': 'IQVIA', 'HOLX': 'Hologic', 'ALGN': 'Align Technology',
    'WAT': 'Waters Corp', 'CRL': 'Charles River',
    # 金融追加
    'MTB': 'M&T Bank', 'FITB': 'Fifth Third', 'RF': 'Regions Financial',
    'CFG': 'Citizens Financial', 'KEY': 'KeyCorp', 'PRU': 'Prudential',
    'MET': 'MetLife', 'AFL': 'Aflac', 'TRV': 'Travelers', 'ALL': 'Allstate', 'CB': 'Chubb',
    # 産業追加
    'GWW': 'W.W. Grainger', 'JCI': 'Johnson Controls', 'ROK': 'Rockwell Automation',
    'SWK': 'Stanley Black & Decker', 'IR': 'Ingersoll Rand', 'TT': 'Trane Technologies',
    'LDOS': 'Leidos', 'GNRC': 'Generac',
    # 一般消費財追加
    'LULU': 'Lululemon', 'ULTA': 'Ulta Beauty', 'DECK': 'Deckers',
    'WSM': 'Williams-Sonoma', 'EBAY': 'eBay', 'ETSY': 'Etsy', 'EXPE': 'Expedia',
    # 生活必需品追加
    'KR': 'Kroger', 'HSY': 'Hershey', 'MKC': 'McCormick',
    'CHD': 'Church & Dwight', 'CLX': 'Clorox', 'BG': 'Bunge',
    # エネルギー追加
    'OVV': 'Ovintiv', 'MRO': 'Marathon Oil', 'HES': 'Hess',
    'APA': 'APA Corp', 'LNG': 'Cheniere Energy', 'CTRA': 'Coterra Energy',
    # 素材追加
    'ALB': 'Albemarle', 'BALL': 'Ball Corp', 'CF': 'CF Industries',
    'MOS': 'Mosaic', 'IP': 'International Paper',
    # 不動産追加
    'EXR': 'Extra Space Storage', 'IRM': 'Iron Mountain', 'EQR': 'Equity Residential',
    'AVB': 'AvalonBay', 'ARE': 'Alexandria Real Estate', 'NNN': 'NNN REIT',
    # 公共追加
    'D': 'Dominion Energy', 'ED': 'Con Edison', 'ETR': 'Entergy',
    'EIX': 'Edison International', 'FE': 'FirstEnergy', 'PPL': 'PPL Corp',
    # 通信・メディア追加
    'PARA': 'Paramount Global', 'LYV': 'Live Nation', 'OMC': 'Omnicom',
    # 自動車追加
    'RACE': 'Ferrari', 'STLA': 'Stellantis',
}

# ── セクター分類辞書（全発掘スキャン対象 + SCAN_STOCKS）─────────────────────────
DISC_SECTORS = {
    # JP SCAN_STOCKS
    '7203':'自動車', '7267':'自動車', '7201':'自動車', '7974':'ゲーム',
    '6758':'電機', '6752':'電機', '6501':'電機', '6503':'電機', '6645':'電機',
    '6902':'自動車部品', '7751':'精密機器', '7741':'精密機器', '7309':'精密機器',
    '6954':'機械', '6861':'電子部品', '8035':'半導体', '6920':'半導体',
    '9984':'IT・通信', '9433':'IT・通信', '9432':'IT・通信', '6702':'IT・通信',
    '6178':'IT・通信', '4704':'IT・通信', '2413':'IT・通信',
    '8306':'金融', '8411':'金融', '8316':'金融', '8604':'金融', '8766':'保険',
    '4661':'娯楽', '7832':'ゲーム', '9766':'ゲーム',
    '4568':'医薬品', '4523':'医薬品', '4502':'医薬品', '4519':'医薬品', '4578':'医薬品',
    '8801':'不動産', '8267':'小売', '3382':'小売', '9843':'小売', '7550':'小売',
    '5401':'鉄鋼', '2802':'食品', '2914':'食品',
    '9022':'交通', '9020':'交通',
    '8002':'商社', '8031':'商社', '8058':'商社',
    '6098':'サービス', '4755':'IT・通信', '6301':'機械', '6326':'機械',
    '6367':'機械', '5020':'エネルギー', '1605':'エネルギー',
    # JP DISCOVERY
    '7011':'重工業', '7012':'重工業', '7013':'重工業', '6113':'機械',
    '6302':'機械', '6305':'機械', '6361':'機械', '6383':'機械',
    '6981':'電子部品', '6762':'電子部品', '6723':'半導体', '6857':'半導体',
    '6971':'電子部品', '6963':'半導体', '6770':'電子部品', '4062':'半導体',
    '6146':'半導体', '6273':'機械', '6479':'電子部品', '6481':'機械',
    '6504':'電機', '6506':'電機', '6594':'電機', '7735':'半導体',
    '6701':'電機', '6724':'精密機器', '6841':'電機', '6952':'電機', '6988':'電子部品',
    '4063':'化学', '4188':'化学', '4183':'化学', '4042':'化学', '3402':'素材',
    '4005':'化学', '4021':'化学', '4061':'化学', '4091':'化学', '4208':'化学',
    '3407':'化学', '3436':'素材', '5201':'素材', '5333':'素材',
    '5411':'鉄鋼', '5802':'素材', '4631':'化学', '3105':'素材', '3401':'素材', '3861':'素材',
    '4901':'精密機器', '7733':'精密機器', '7731':'精密機器', '4543':'医療機器', '7762':'精密機器',
    '2503':'食品', '2502':'食品', '2801':'食品', '2269':'食品',
    '4452':'日用品', '2282':'食品', '1332':'食品', '2002':'食品',
    '8830':'不動産', '3231':'不動産', '3289':'不動産', '8802':'不動産',
    '8750':'保険', '8725':'保険', '8308':'金融', '8354':'金融', '7186':'金融',
    '8309':'金融', '8601':'証券', '8630':'保険', '8697':'金融',
    '9101':'海運', '9104':'海運', '9107':'海運',
    '5108':'ゴム・タイヤ', '7270':'自動車', '7269':'自動車', '6471':'自動車部品',
    '5110':'ゴム・タイヤ', '8015':'商社', '7211':'自動車', '7261':'自動車',
    '7272':'自動車', '5101':'ゴム・タイヤ',
    '4507':'医薬品', '4527':'医薬品', '4536':'医薬品', '4151':'医薬品',
    '4307':'IT・通信', '9613':'IT・通信', '2432':'IT・通信', '4689':'IT・通信',
    '4324':'IT・通信', '6460':'ゲーム', '7951':'楽器', '3659':'IT・通信', '1721':'IT・通信',
    '9983':'小売', '2651':'小売', '3099':'小売', '8233':'小売',
    '3048':'小売', '9831':'小売', '8252':'小売',
    '8001':'商社', '8053':'商社', '2768':'商社',
    '1801':'建設', '1802':'建設', '1803':'建設', '1812':'建設',
    '1928':'建設', '1925':'建設',
    '9005':'交通', '9021':'交通', '9064':'物流', '9201':'交通', '9202':'交通',
    '5019':'エネルギー', '5631':'機械', '5803':'素材',
    '9503':'エネルギー', '9531':'エネルギー', '9501':'エネルギー',
    '9532':'エネルギー', '9735':'サービス',
    # US SCAN_STOCKS
    'AAPL':'テクノロジー', 'MSFT':'テクノロジー', 'NVDA':'テクノロジー',
    'GOOGL':'テクノロジー', 'AMZN':'一般消費財', 'META':'テクノロジー',
    'TSLA':'自動車', 'JPM':'金融', 'V':'金融', 'JNJ':'ヘルスケア',
    'WMT':'生活必需品', 'PG':'生活必需品', 'MA':'金融', 'UNH':'ヘルスケア',
    'HD':'一般消費財', 'CVX':'エネルギー', 'LLY':'ヘルスケア', 'ABBV':'ヘルスケア',
    'MRK':'ヘルスケア', 'KO':'生活必需品', 'PEP':'生活必需品', 'XOM':'エネルギー',
    'BAC':'金融', 'AVGO':'テクノロジー', 'COST':'生活必需品', 'ORCL':'テクノロジー',
    'CSCO':'テクノロジー', 'AMD':'テクノロジー', 'CRM':'テクノロジー',
    'DIS':'通信・メディア', 'NFLX':'通信・メディア',
    # US DISCOVERY
    'INTC':'テクノロジー', 'QCOM':'テクノロジー', 'TXN':'テクノロジー',
    'MU':'テクノロジー', 'LRCX':'テクノロジー', 'AMAT':'テクノロジー',
    'KLAC':'テクノロジー', 'ADI':'テクノロジー', 'MRVL':'テクノロジー',
    'NXPI':'テクノロジー', 'ADBE':'テクノロジー', 'NOW':'テクノロジー',
    'INTU':'テクノロジー', 'ADSK':'テクノロジー', 'CDNS':'テクノロジー',
    'SNPS':'テクノロジー', 'ANSS':'テクノロジー', 'FTNT':'テクノロジー',
    'CTSH':'テクノロジー', 'HPQ':'テクノロジー', 'HPE':'テクノロジー',
    'NTAP':'テクノロジー', 'MSI':'テクノロジー', 'GLW':'テクノロジー',
    'APH':'テクノロジー', 'PYPL':'金融', 'UBER':'一般消費財',
    'PLTR':'テクノロジー', 'SNOW':'テクノロジー', 'DDOG':'テクノロジー', 'ABNB':'一般消費財',
    'GS':'金融', 'MS':'金融', 'C':'金融', 'WFC':'金融', 'BLK':'金融',
    'AXP':'金融', 'SCHW':'金融', 'USB':'金融',
    'CME':'金融', 'ICE':'金融', 'SPGI':'金融', 'MCO':'金融', 'AON':'金融',
    'MMC':'金融', 'FI':'金融', 'FIS':'金融', 'GPN':'金融',
    'STT':'金融', 'BK':'金融', 'BX':'金融', 'KKR':'金融', 'AMP':'金融',
    'TMO':'ヘルスケア', 'DHR':'ヘルスケア', 'ISRG':'ヘルスケア', 'MDT':'ヘルスケア',
    'BSX':'ヘルスケア', 'SYK':'ヘルスケア', 'ABT':'ヘルスケア',
    'AMGN':'ヘルスケア', 'GILD':'ヘルスケア', 'BMY':'ヘルスケア',
    'PFE':'ヘルスケア', 'REGN':'ヘルスケア', 'VRTX':'ヘルスケア',
    'ELV':'ヘルスケア', 'HCA':'ヘルスケア', 'CVS':'ヘルスケア', 'CI':'ヘルスケア',
    'HUM':'ヘルスケア', 'ZTS':'ヘルスケア', 'BDX':'ヘルスケア', 'IDXX':'ヘルスケア',
    'EW':'ヘルスケア', 'RMD':'ヘルスケア',
    'NKE':'一般消費財', 'SBUX':'一般消費財', 'MCD':'一般消費財', 'CMG':'一般消費財',
    'TGT':'一般消費財', 'LOW':'一般消費財', 'TJX':'一般消費財',
    'BKNG':'一般消費財', 'MAR':'一般消費財', 'HLT':'一般消費財', 'ROST':'一般消費財',
    'ORLY':'一般消費財', 'AZO':'一般消費財', 'DHI':'一般消費財', 'LEN':'一般消費財',
    'YUM':'一般消費財', 'DRI':'一般消費財', 'GRMN':'テクノロジー',
    'T':'通信', 'VZ':'通信', 'TMUS':'通信', 'CMCSA':'通信',
    'CHTR':'通信', 'EA':'通信・メディア', 'TTWO':'通信・メディア',
    'MDLZ':'生活必需品', 'PM':'生活必需品', 'MO':'生活必需品', 'CL':'生活必需品',
    'GIS':'生活必需品', 'KMB':'生活必需品', 'STZ':'生活必需品', 'SYY':'生活必需品',
    'ADM':'生活必需品',
    'CAT':'産業', 'DE':'産業', 'HON':'産業', 'ETN':'産業', 'GE':'産業',
    'RTX':'産業', 'LMT':'産業', 'NOC':'産業', 'EMR':'産業',
    'UPS':'産業', 'FDX':'産業', 'UNP':'産業', 'NSC':'産業', 'CSX':'産業',
    'PH':'産業', 'ITW':'産業', 'ADP':'産業', 'WM':'産業', 'RSG':'産業',
    'MMM':'産業', 'BA':'産業', 'FAST':'産業', 'CTAS':'産業',
    'OTIS':'産業', 'CARR':'産業',
    'COP':'エネルギー', 'SLB':'エネルギー', 'PSX':'エネルギー', 'EOG':'エネルギー',
    'OXY':'エネルギー', 'VLO':'エネルギー', 'MPC':'エネルギー', 'KMI':'エネルギー',
    'WMB':'エネルギー', 'DVN':'エネルギー', 'HAL':'エネルギー',
    'LIN':'素材', 'APD':'素材', 'ECL':'素材', 'SHW':'素材', 'NUE':'素材',
    'FCX':'素材', 'PPG':'素材', 'NEM':'素材', 'DD':'素材', 'DOW':'素材',
    'NEE':'公共', 'DUK':'公共', 'SO':'公共', 'AEP':'公共', 'EXC':'公共',
    'XEL':'公共', 'WEC':'公共',
    'AMT':'不動産', 'PLD':'不動産', 'CCI':'不動産', 'EQIX':'不動産',
    'PSA':'不動産', 'DLR':'不動産', 'WELL':'不動産', 'SPG':'不動産',
    'O':'不動産', 'VICI':'不動産',
    'F':'自動車', 'GM':'自動車',
    # JP追加分
    '5713':'非鉄金属', '5801':'非鉄金属', '5714':'非鉄金属',
    '8591':'その他金融', '8253':'その他金融', '7182':'金融',
    '2871':'食品', '2875':'食品', '2897':'食品', '2811':'食品', '2593':'食品',
    '3405':'化学', '4182':'化学', '4004':'化学', '4911':'化学',
    '6366':'機械', '6472':'機械', '6592':'機械', '6103':'機械', '6141':'機械',
    '6448':'電機', '4506':'医薬品', '4530':'医薬品',
    '1720':'建設', '1860':'建設', '5233':'素材',
    '9048':'交通', '9044':'交通', '9041':'交通', '9042':'交通',
    '9301':'物流', '9302':'物流', '9303':'物流',
    '1333':'食品', '3086':'小売',
    '4385':'IT・通信', '3697':'IT・通信', '6526':'半導体', '6976':'電子部品',
    '6753':'電機', '3591':'繊維',
    # US追加分
    'CRWD':'テクノロジー', 'ZS':'テクノロジー', 'OKTA':'テクノロジー',
    'WDAY':'テクノロジー', 'VEEV':'テクノロジー', 'TEAM':'テクノロジー',
    'NET':'テクノロジー', 'MDB':'テクノロジー', 'DOCU':'テクノロジー', 'TTD':'テクノロジー',
    'MPWR':'テクノロジー', 'ON':'テクノロジー', 'SWKS':'テクノロジー',
    'MCHP':'テクノロジー', 'WDC':'テクノロジー', 'STX':'テクノロジー',
    'MRNA':'ヘルスケア', 'BIIB':'ヘルスケア', 'DXCM':'ヘルスケア', 'PODD':'ヘルスケア',
    'IQV':'ヘルスケア', 'HOLX':'ヘルスケア', 'ALGN':'ヘルスケア',
    'WAT':'ヘルスケア', 'CRL':'ヘルスケア',
    'MTB':'金融', 'FITB':'金融', 'RF':'金融', 'CFG':'金融', 'KEY':'金融',
    'PRU':'金融', 'MET':'金融', 'AFL':'金融', 'TRV':'金融', 'ALL':'金融', 'CB':'金融',
    'GWW':'産業', 'JCI':'産業', 'ROK':'産業', 'SWK':'産業', 'IR':'産業',
    'TT':'産業', 'LDOS':'産業', 'GNRC':'産業',
    'LULU':'一般消費財', 'ULTA':'一般消費財', 'DECK':'一般消費財',
    'WSM':'一般消費財', 'EBAY':'一般消費財', 'ETSY':'一般消費財', 'EXPE':'一般消費財',
    'KR':'生活必需品', 'HSY':'生活必需品', 'MKC':'生活必需品',
    'CHD':'生活必需品', 'CLX':'生活必需品', 'BG':'生活必需品',
    'OVV':'エネルギー', 'MRO':'エネルギー', 'HES':'エネルギー',
    'APA':'エネルギー', 'LNG':'エネルギー', 'CTRA':'エネルギー',
    'ALB':'素材', 'BALL':'素材', 'CF':'素材', 'MOS':'素材', 'IP':'素材',
    'EXR':'不動産', 'IRM':'不動産', 'EQR':'不動産', 'AVB':'不動産',
    'ARE':'不動産', 'NNN':'不動産',
    'D':'公共', 'ED':'公共', 'ETR':'公共', 'EIX':'公共', 'FE':'公共', 'PPL':'公共',
    'PARA':'通信・メディア', 'LYV':'通信・メディア', 'OMC':'通信・メディア',
    'RACE':'自動車', 'STLA':'自動車',
}

# yfinance の英語セクター名 → 日本語マッピング（DISC_SECTORS にない銘柄用）
_YF_SECTOR_JA: dict = {
    'Technology': 'テクノロジー',
    'Financial Services': '金融',
    'Healthcare': 'ヘルスケア',
    'Consumer Cyclical': '一般消費財',
    'Consumer Defensive': '生活必需品',
    'Energy': 'エネルギー',
    'Communication Services': '通信',
    'Industrials': '産業',
    'Basic Materials': '素材',
    'Real Estate': '不動産',
    'Utilities': '公益事業',
}

SUPABASE_URL       = os.environ.get('SUPABASE_URL', '')
SUPABASE_KEY       = os.environ.get('SUPABASE_KEY', '')
GEMINI_API_KEY     = os.environ.get('GEMINI_API_KEY', '')

# AI解説に使うモデル（上から順に試す）。終了予定は次のページで確認できる:
# https://ai.google.dev/gemini-api/docs/deprecations
# 疎通確認は /api/debug/gemini-test（このリストをそのまま試す）
GEMINI_MODELS = [
    'gemini-3.5-flash-lite',
    'gemini-2.5-flash-lite',
    'gemini-3.6-flash',        # 混雑(503)やタイムアウトが多いため最後
]

# ── マルチプロファイル ヘルパー ──────────────────────────────────────────────
def _safe_profile(profile: str) -> str:
    """プロファイル名を英数字・_・- に正規化（最大 20 文字）"""
    if not profile:
        return ''
    return _re.sub(r'[^a-zA-Z0-9_-]', '', str(profile))[:20]

def _pkey(key: str, profile: str) -> str:
    """プロファイル付き Supabase キー  例: watchlist_dad"""
    p = _safe_profile(profile)
    return f'{key}_{p}' if p else key

def _pfile(filepath: str, profile: str) -> str:
    """プロファイル付きローカルファイルパス  例: watchlist_dad.json"""
    p = _safe_profile(profile)
    if not p:
        return filepath
    base, ext = os.path.splitext(filepath)
    return f'{base}_{p}{ext}'

def _req_profile() -> str:
    """リクエストからプロファイルを取得（GETパラ or POSTボディ）"""
    p = request.args.get('profile', '')
    if not p:
        p = (request.get_json(silent=True) or {}).get('profile', '')
    return _safe_profile(p)

# ── 発掘スキャン キャッシュ定数 ─────────────────────────────────────────────
DISC_CACHE_FILE = 'disc_cache.json'
SCAN_CACHE_FILE = 'scan_cache.json'

# ── AI解説キャッシュ（永続化 + メモリキャッシュ）────────────────────────────
AI_COMMENTS_FILE = 'ai_comments.json'
_AI_CACHE_TTL    = 14 * 24 * 3600   # 2週間


def _load_ai_comments() -> dict:
    """ai_comments.json または Supabase から読み込む（古いエントリは除外）"""
    data: dict = {}
    if SUPABASE_URL and SUPABASE_KEY:
        sb = _sb_load('ai_comments')
        if isinstance(sb, dict):
            data = sb
    if not data:
        try:
            with open(AI_COMMENTS_FILE, encoding='utf-8') as f:
                data = json.load(f)
        except Exception:
            data = {}
    # 期限切れエントリを除去してから返す
    now = time.time()
    return {k: v for k, v in data.items()
            if isinstance(v, dict) and now - v.get('ts', 0) < _AI_CACHE_TTL}


def _save_ai_comments(cache: dict) -> None:
    """ai_comments.json と Supabase に保存"""
    try:
        with open(AI_COMMENTS_FILE, 'w', encoding='utf-8') as f:
            json.dump(cache, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f'[ai_comments] save error: {e}')
    if SUPABASE_URL and SUPABASE_KEY:
        _sb_save('ai_comments', cache)


# 起動時にキャッシュをファイルから読み込む（Supabase/_sb_load使用のため後で初期化）
_ai_cache: dict = {}


def _sb_headers():
    return {
        'apikey': SUPABASE_KEY,
        'Authorization': f'Bearer {SUPABASE_KEY}',
        'Content-Type': 'application/json',
    }


def _sb_load(key):
    """Supabaseのsettingsテーブルからvalueを取得する"""
    try:
        res = http_requests.get(
            f'{SUPABASE_URL}/rest/v1/settings',
            params={'key': f'eq.{key}', 'select': 'value', 'limit': '1'},
            headers=_sb_headers(), timeout=5
        )
        if res.status_code != 200:
            print(f'Supabase load error ({key}): HTTP {res.status_code} {res.text[:100]}')
            return None
        data = json.loads(res.content.decode('utf-8'))
        if isinstance(data, list) and data:
            return data[0]['value']
    except Exception as e:
        print(f'Supabase load error ({key}): {type(e).__name__}: {e}')
    return None


def _sb_save(key, value):
    """Supabaseのsettingsテーブルにvalueをupsertする（PATCH→なければINSERT）"""
    try:
        base = f'{SUPABASE_URL}/rest/v1/settings'
        h = _sb_headers()
        h_count = {**h, 'Prefer': 'count=exact'}
        # まず既存行をPATCH（UPDATE）
        patch_resp = http_requests.patch(
            base,
            params={'key': f'eq.{key}'},
            json={'value': value},
            headers=h_count,
            timeout=10,
        )
        if patch_resp.status_code in (200, 204):
            cr = patch_resp.headers.get('Content-Range', '')
            # Content-Range: */0 or 0-0/0 → 0件更新 → INSERT必要
            # Content-Range: 0-0/1 → 1件更新 → 成功
            try:
                updated = int(cr.split('/')[-1])
            except Exception:
                updated = -1  # 不明な場合はINSERTも試みる
            if updated > 0:
                return True  # 更新成功
        # 行が存在しない or PATCH失敗 → INSERT
        ins_resp = http_requests.post(
            base,
            json={'key': key, 'value': value},
            headers=h,
            timeout=10,
        )
        if ins_resp.status_code not in (200, 201, 204):
            print(f'Supabase save error ({key}): HTTP {ins_resp.status_code} {ins_resp.text[:200]}')
            return False
        return True
    except Exception as e:
        print(f'Supabase save error ({key}): {e}')
    return False


def load_watchlist(profile: str = '') -> list:
    key  = _pkey('watchlist', profile)
    fpath = _pfile(WATCHLIST_FILE, profile)
    if SUPABASE_URL and SUPABASE_KEY:
        data = _sb_load(key)
        if data is not None:
            return data
        # Supabaseが空だがローカルにデータがある → Supabaseへ自動同期
        if os.path.exists(fpath):
            try:
                with open(fpath, 'r', encoding='utf-8') as f:
                    local_data = json.load(f)
                if local_data:
                    print(f'[watchlist] Supabaseが空 → ローカルから自動同期: {local_data}')
                    _sb_save(key, local_data)
                    return local_data
            except Exception:
                pass
    if os.path.exists(fpath):
        try:
            with open(fpath, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            pass
    return [] if profile else DEFAULT_WATCHLIST.copy()


def save_watchlist(wl: list, profile: str = '') -> None:
    key   = _pkey('watchlist', profile)
    fpath = _pfile(WATCHLIST_FILE, profile)
    sb_ok = False
    if SUPABASE_URL and SUPABASE_KEY:
        sb_ok = _sb_save(key, wl)
        if not sb_ok:
            print(f'[watchlist] Supabase保存失敗 → ローカルファイルに保存: {fpath}')
    # ローカルファイルにも常に書く（Supabase障害時の保険 / セッション内バックアップ）
    try:
        with open(fpath, 'w', encoding='utf-8') as f:
            json.dump(wl, f, ensure_ascii=False)
    except Exception as e:
        print(f'[watchlist] ローカル保存エラー: {e}')


def load_metadata(profile: str = '') -> dict:
    key   = _pkey('metadata', profile)
    fpath = _pfile(METADATA_FILE, profile)
    if SUPABASE_URL and SUPABASE_KEY:
        data = _sb_load(key)
        if data is not None:
            return data
        # Supabaseが空だがローカルにデータがある → 自動同期
        if os.path.exists(fpath):
            try:
                with open(fpath, 'r', encoding='utf-8') as f:
                    local_data = json.load(f)
                if local_data:
                    print(f'[metadata] Supabaseが空 → ローカルから自動同期')
                    _sb_save(key, local_data)
                    return local_data
            except Exception:
                pass
    if os.path.exists(fpath):
        try:
            with open(fpath, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_metadata(meta: dict, profile: str = '') -> None:
    key   = _pkey('metadata', profile)
    fpath = _pfile(METADATA_FILE, profile)
    sb_ok = False
    if SUPABASE_URL and SUPABASE_KEY:
        sb_ok = _sb_save(key, meta)
        if not sb_ok:
            print(f'[metadata] Supabase保存失敗 → ローカルファイルに保存: {fpath}')
    try:
        with open(fpath, 'w', encoding='utf-8') as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f'[metadata] ローカル保存エラー: {e}')


def load_orders(profile: str = '') -> list:
    key   = _pkey('orders', profile)
    fpath = _pfile(ORDERS_FILE, profile)
    if SUPABASE_URL and SUPABASE_KEY:
        data = _sb_load(key)
        if data and isinstance(data.get('orders'), list):
            return data['orders']
        # Supabaseにない場合はローカルから読み込んでSupabaseに同期
        if os.path.exists(fpath):
            try:
                with open(fpath, 'r', encoding='utf-8') as f:
                    local = json.load(f)
                if local:
                    _sb_save(key, {'orders': local})
                    print(f'[orders] ローカル→Supabase同期: {len(local)}件')
                return local
            except Exception:
                pass
    elif os.path.exists(fpath):
        try:
            with open(fpath, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            pass
    return []


def save_orders(orders: list, profile: str = '') -> None:
    key   = _pkey('orders', profile)
    fpath = _pfile(ORDERS_FILE, profile)
    if SUPABASE_URL and SUPABASE_KEY:
        ok = _sb_save(key, {'orders': orders})
        if not ok:
            print(f'[orders] Supabase保存失敗 → ローカルのみ保存: {fpath}')
    try:
        with open(fpath, 'w', encoding='utf-8') as f:
            json.dump(orders, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f'[orders] ローカル保存エラー: {e}')


def enrich_with_metadata(result: dict, profile: str = '', metadata: dict = None) -> dict:
    meta  = metadata if metadata is not None else load_metadata(profile)
    entry = meta.get(result['ticker'], {})
    result['custom_name'] = entry.get('custom_name', '')
    result['memo']        = entry.get('memo', '')
    # DISC_SECTORS優先、なければfetch_stock_dataが取得したsectorを維持
    result['sector']      = DISC_SECTORS.get(result['ticker'], '') or result.get('sector', '')
    return result


# 東証以外の国内取引所（福証・札証・名証）。日本の表記「6076@F」を
# Yahoo Finance の表記「6076.F」に変換する（Yahooの検索は「6076@F.T」を返すこともある）
_JP_REGIONAL_RE = _re.compile(r'^(\d{3}[0-9A-Z])[@.](F|S|N)(?:\.T)?$')
_JP_SYMBOL_RE   = _re.compile(r'^\d{3}[0-9A-Z]\.(T|F|S|N)$')


def is_jp_symbol(symbol: str) -> bool:
    return bool(_JP_SYMBOL_RE.match(symbol or ''))


def normalize_ticker(ticker: str) -> str:
    t = ticker.strip().upper()
    m = _JP_REGIONAL_RE.match(t)
    if m:
        return f'{m.group(1)}.{m.group(2)}'
    if t.endswith('.T'):
        return t
    if t.isdigit():
        return t + '.T'
    # 日本株の英数字混在コード（例: 141A, 143A）
    import re
    if re.match(r'^\d{3}[A-Z]$', t):
        return t + '.T'
    return t


def display_ticker(symbol: str) -> str:
    return symbol[:-2] if symbol.endswith('.T') else symbol


def strip_tz(index):
    """取引所の現地時間のまま tz 情報だけ外す。

    tz_convert(None) だと UTC に変換されるため、日本株(Asia/Tokyo)の
    月初 00:00 が前月末 15:00 になり、月足ラベルが1ヶ月前にずれてしまう。
    """
    if getattr(index, 'tz', None) is None:
        return index
    return index.tz_localize(None)


def calculate_macd(prices, fast=12, slow=26, signal=4):
    ema_fast = prices.ewm(span=fast, min_periods=fast, adjust=False).mean()
    ema_slow = prices.ewm(span=slow, min_periods=slow, adjust=False).mean()
    macd = ema_fast - ema_slow
    sig = macd.ewm(span=signal, min_periods=signal, adjust=False).mean()
    hist = macd - sig
    return macd, sig, hist


def calculate_rsi(prices, period=14):
    """RSI(相対力指数)。Wilderのスムージング（alpha=1/period）で算出。"""
    delta = prices.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss
    rsi = 100 - (100 / (1 + rs))
    rsi[(avg_loss == 0) & (avg_gain > 0)] = 100.0
    rsi[(avg_loss == 0) & (avg_gain == 0)] = 50.0
    return rsi


def get_signal(macd, sig):
    valid_m = macd.dropna()
    valid_s = sig.dropna()
    if len(valid_m) < 2 or len(valid_s) < 2:
        return '様子見', 'neutral'

    prev_m, curr_m = float(valid_m.iloc[-2]), float(valid_m.iloc[-1])
    prev_s, curr_s = float(valid_s.iloc[-2]), float(valid_s.iloc[-1])

    if prev_m <= prev_s and curr_m > curr_s:
        return '買い', 'buy'
    if prev_m >= prev_s and curr_m < curr_s:
        return '売り', 'sell'
    if curr_m > curr_s:
        return '上昇トレンド', 'bullish'
    if curr_m < curr_s:
        return '下降トレンド', 'bearish'
    return '様子見', 'neutral'


def scan_stock_data(ticker: str) -> dict:
    """スキャン専用の軽量取得（stock.infoをスキップして高速化）"""
    symbol = normalize_ticker(ticker)
    stock  = yf.Ticker(symbol)

    start_str = (datetime.now() - timedelta(days=365 * 10 + 90)).strftime('%Y-%m-%d')
    raw = stock.history(start=start_str, interval='1wk')
    if raw.empty:
        raise ValueError(f'データが見つかりません: {symbol}')
    # 現地時間のまま tz を外してから月足に集計する（日本株の月ラベルずれ防止）
    raw.index = strip_tz(raw.index)

    hist = raw.resample('MS').agg(
        Close=('Close', 'last'),
    ).dropna(subset=['Close'])

    disp      = display_ticker(symbol)
    is_jp     = is_jp_symbol(symbol)
    currency  = 'JPY' if is_jp else 'USD'
    curr_price = float(hist['Close'].iloc[-1])
    prev_close = float(hist['Close'].iloc[-2]) if len(hist) >= 2 else curr_price

    # fast_info だけ使う（info より大幅に速い）
    # NaN は bool(NaN)==True なので isfinite で明示チェック
    try:
        fi = stock.fast_info
        currency = getattr(fi, 'currency', currency) or currency
        lp = getattr(fi, 'last_price', None)
        pc = getattr(fi, 'previous_close', None)
        try:
            if lp is not None and _math.isfinite(float(lp)): curr_price = float(lp)
        except (TypeError, ValueError):
            pass
        try:
            if pc is not None and _math.isfinite(float(pc)): prev_close = float(pc)
        except (TypeError, ValueError):
            pass
    except Exception:
        pass

    change = curr_price - prev_close
    try:
        change_pct = (change / prev_close * 100) if (prev_close and _math.isfinite(prev_close)) else 0.0
        if not _math.isfinite(change_pct): change_pct = 0.0
    except Exception:
        change_pct = 0.0

    close = hist['Close']
    macd, sig, hist_s = calculate_macd(close)
    signal_text, signal_type = get_signal(macd, sig)

    last_gc = last_dc = None
    m_vals = macd.dropna()
    s_vals = sig.reindex(m_vals.index).dropna()
    common = m_vals.index.intersection(s_vals.index)
    for i in range(1, len(common)):
        pm, cm = float(m_vals[common[i-1]]), float(m_vals[common[i]])
        ps, cs = float(s_vals[common[i-1]]), float(s_vals[common[i]])
        if pm <= ps and cm > cs:
            last_gc = common[i].strftime('%Y-%m')
        elif pm >= ps and cm < cs:
            last_dc = common[i].strftime('%Y-%m')

    # 週足MACD（早期シグナル検知用）: 月足確定前に週足ベースでクロスの兆候を捉える
    w_close = raw['Close'].dropna()
    weekly_signal, weekly_signal_type, weekly_signal_date = '様子見', 'neutral', None
    if len(w_close) >= 35:
        w_macd, w_sig, _ = calculate_macd(w_close)
        weekly_signal, weekly_signal_type = get_signal(w_macd, w_sig)
        weekly_signal_date = strip_tz(w_close.index)[-1].strftime('%Y-%m-%d')

    def _lv(s):
        d = s.dropna()
        return round(float(d.iloc[-1]), 4) if not d.empty else 0.0

    # ミニチャート用: 直近18ヶ月のデータ
    chart_n = min(18, len(hist))
    chart_close = [round(float(v), 4) for v in hist['Close'].iloc[-chart_n:].tolist()]
    macd_hist_full = (macd - sig).fillna(0)
    chart_macd_hist = [round(float(v), 6) for v in macd_hist_full.iloc[-chart_n:].tolist()]

    return {
        'ticker':          disp,
        'symbol':          symbol,
        'name':            STOCK_NAMES.get(disp, disp),
        'currency':        currency,
        'current_price':   curr_price,
        'change':          change,
        'change_pct':      change_pct,
        'signal':          signal_text,
        'signal_type':     signal_type,
        'macd_value':      _lv(macd),
        'signal_value':    _lv(sig),
        'histogram_value': _lv(hist_s),
        'last_gc':         last_gc,
        'last_dc':         last_dc,
        'custom_name':     '',
        'memo':            '',
        'chart_close':     chart_close,
        'chart_macd_hist': chart_macd_hist,
        'next_earnings':   None,
        'weekly_signal':      weekly_signal,
        'weekly_signal_type': weekly_signal_type,
        'weekly_signal_date': weekly_signal_date,
    }


# 月足ベースの指標は数分程度古くても実用上問題ないため、Yahoo Financeへの
# 問い合わせ結果を短時間キャッシュしてウォッチリストの再読み込みを高速化する
_STOCK_CACHE: dict = {}
_STOCK_CACHE_TTL = 180  # 秒


def fetch_stock_data_cached(ticker: str, force: bool = False, need_earnings: bool = False) -> dict:
    key = normalize_ticker(ticker)
    if not force:
        cached = _STOCK_CACHE.get(key)
        if cached and time.time() - cached[0] < _STOCK_CACHE_TTL:
            if not need_earnings or cached[1].get('earnings_checked'):
                return cached[1]
    data = fetch_stock_data(ticker, need_earnings=need_earnings)
    _STOCK_CACHE[key] = (time.time(), data)
    return data


def _extract_next_earnings(cal) -> str | None:
    """yfinanceのcalendarオブジェクトから直近の決算予定日を取り出す"""
    if not cal:
        return None
    dates = cal.get('Earnings Date', [])
    if not isinstance(dates, list):
        dates = [dates] if dates else []
    today = datetime.now().date()
    for d in sorted(dates):
        try:
            if hasattr(d, 'strftime'):
                if d > today:
                    return d.strftime('%Y-%m-%d')
            else:
                ts = pd.Timestamp(d)
                if ts.tzinfo:
                    ts = ts.tz_convert(None)
                if ts.date() > today:
                    return ts.strftime('%Y-%m-%d')
        except Exception:
            pass
    return None


def fetch_stock_data(ticker: str, need_earnings: bool = True) -> dict:
    symbol = normalize_ticker(ticker)
    stock = yf.Ticker(symbol)

    # Yahoo Finance caps monthly interval at ~7 years; fetch weekly and resample
    start_str = (datetime.now() - timedelta(days=365 * 10 + 90)).strftime('%Y-%m-%d')
    raw = stock.history(start=start_str, interval='1wk')
    if raw.empty:
        raise ValueError(f'データが見つかりません: {symbol}')
    # 現地時間のまま tz を外してから月足に集計する（日本株の月ラベルずれ防止）
    raw.index = strip_tz(raw.index)

    hist = raw.resample('MS').agg(
        Open=('Open', 'first'),
        High=('High', 'max'),
        Low=('Low', 'min'),
        Close=('Close', 'last'),
        Volume=('Volume', 'sum'),
    ).dropna(subset=['Close'])

    name = symbol
    currency = 'JPY' if is_jp_symbol(symbol) else 'USD'
    current_price = float(hist['Close'].iloc[-1])
    prev_close = float(hist['Close'].iloc[-2]) if len(hist) >= 2 else current_price
    sector_yf = ''

    try:
        info = stock.info or {}
        name = info.get('longName') or info.get('shortName') or symbol
        currency = info.get('currency') or currency
        current_price = float(
            info.get('currentPrice') or info.get('regularMarketPrice') or current_price
        )
        prev_close = float(info.get('previousClose') or prev_close)
        sector_yf = info.get('sector', '') or ''
    except Exception:
        try:
            fi = stock.fast_info
            currency = getattr(fi, 'currency', currency) or currency
            lp2 = getattr(fi, 'last_price', None)
            pc2 = getattr(fi, 'previous_close', None)
            try:
                if lp2 is not None and _math.isfinite(float(lp2)): current_price = float(lp2)
            except (TypeError, ValueError):
                pass
            try:
                if pc2 is not None and _math.isfinite(float(pc2)): prev_close = float(pc2)
            except (TypeError, ValueError):
                pass
        except Exception:
            pass

    change = current_price - prev_close
    try:
        change_pct = (change / prev_close * 100) if (prev_close and _math.isfinite(prev_close)) else 0.0
        if not _math.isfinite(change_pct): change_pct = 0.0
    except Exception:
        change_pct = 0.0

    close = hist['Close']
    macd, sig, hist_vals = calculate_macd(close)
    signal_text, signal_type = get_signal(macd, sig)
    rsi = calculate_rsi(close)

    # 次月の推定MACD: 「株価が現在値のまま変わらなかった場合」の仮定で
    # 来月分のダミー月を1つ追加してMACDを再計算する（あくまで参考値）
    next_month_label = None
    next_month_macd = next_month_sig = next_month_hist = None
    next_month_signal_text = next_month_signal_type = None
    try:
        last_month_dt = strip_tz(hist.index)[-1]
        next_month_dt = (last_month_dt + pd.DateOffset(months=1)).replace(day=1)
        next_month_label = next_month_dt.strftime('%Y-%m')
        ext_close = pd.concat([close, pd.Series([current_price], index=[next_month_dt])])
        ext_macd, ext_sig, ext_hist = calculate_macd(ext_close)
        next_month_macd = round(float(ext_macd.iloc[-1]), 6)
        next_month_sig  = round(float(ext_sig.iloc[-1]), 6)
        next_month_hist = round(float(ext_hist.iloc[-1]), 6)
        next_month_signal_text, next_month_signal_type = get_signal(ext_macd, ext_sig)
    except Exception:
        pass

    # 週足MACD（早期シグナル検知用）: 月足確定前に週足ベースでクロスの兆候を捉える
    w_close = raw['Close'].dropna()
    weekly_signal, weekly_signal_type, weekly_signal_date = '様子見', 'neutral', None
    weekly_recent = None
    if len(w_close) >= 35:  # ウォームアップ(slow=26)に必要な最低本数
        w_macd, w_sig, w_hist_vals = calculate_macd(w_close)
        weekly_signal, weekly_signal_type = get_signal(w_macd, w_sig)
        w_idx = strip_tz(w_close.index)
        weekly_signal_date = w_idx[-1].strftime('%Y-%m-%d')

        # 当月（まだ月足が確定していない月）の週足データのみ抜き出す
        # → 月足確定前の早期シグナルとして当月分だけ表示する
        # ただし週足バーは月をまたぐことがあるため、バーの開始日ではなく
        # 「その週が当月に食い込んでいるか（開始日+6日 >= 当月1日）」で判定する。
        # → 月初め（当月分の週足バーがまだ1本も確定していない期間）でも、
        #   直近の週足バーが当月分の値を反映していれば早期シグナルとして表示できる。
        current_month_start = datetime.now().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        mask = (w_idx + pd.Timedelta(days=6)) >= current_month_start
        if mask.any():
            weekly_recent = {
                'dates':     w_idx[mask].strftime('%Y-%m-%d').tolist(),
                'close':     [round(float(v), 2) for v in w_close[mask]],
                'macd':      [None if pd.isna(v) else round(float(v), 6) for v in w_macd[mask]],
                'signal':    [None if pd.isna(v) else round(float(v), 6) for v in w_sig[mask]],
                'histogram': [None if pd.isna(v) else round(float(v), 6) for v in w_hist_vals[mask]],
            }

    idx = strip_tz(hist.index)
    all_dates = idx.strftime('%Y-%m').tolist()

    def _last(series):
        d = series.dropna()
        return round(float(d.iloc[-1]), 6) if not d.empty else 0.0

    def padded(series):
        """Align series with all_dates; use None where NaN (MACD warmup)."""
        return [None if pd.isna(v) else round(float(v), 6) for v in series]

    # ゴールデンクロス・デッドクロスの発生日を検出
    last_gc = last_dc = None
    m_vals = macd.dropna()
    s_vals = sig.reindex(m_vals.index).dropna()
    common = m_vals.index.intersection(s_vals.index)
    for i in range(1, len(common)):
        pm, cm = float(m_vals[common[i-1]]), float(m_vals[common[i]])
        ps, cs = float(s_vals[common[i-1]]), float(s_vals[common[i]])
        if pm <= ps and cm > cs:
            last_gc = common[i].strftime('%Y-%m')
        elif pm >= ps and cm < cs:
            last_dc = common[i].strftime('%Y-%m')

    # RSIが現在「買われすぎ(≥70)」「売られすぎ(≤30)」の場合、その状態が何月から
    # 連続して続いているか（＝閾値を跨いだ時期）を検出する
    def _rsi_streak_start(series, in_zone):
        valid = series.dropna()
        if valid.empty or not in_zone(float(valid.iloc[-1])):
            return None
        start = valid.index[-1]
        for i in range(len(valid) - 2, -1, -1):
            if in_zone(float(valid.iloc[i])):
                start = valid.index[i]
            else:
                break
        return start.strftime('%Y-%m')

    rsi_overbought_since = _rsi_streak_start(rsi, lambda v: v >= 70)
    rsi_oversold_since   = _rsi_streak_start(rsi, lambda v: v <= 30)

    # セクター: DISC_SECTORS優先（日本語）、なければ yfinance から翻訳して取得
    disp_t = display_ticker(symbol)
    sector = DISC_SECTORS.get(disp_t, '') or _YF_SECTOR_JA.get(sector_yf, sector_yf)

    # 銘柄名: STOCK_NAMES辞書（日本語）優先、なければyfinanceの英語名
    name = STOCK_NAMES.get(disp_t) or name

    # 決算日: ウォッチリスト一覧の読み込み時は使われない項目なので、
    # 必要な時（詳細パネルを開く時など）だけ取得して通信回数を減らす
    next_earnings = None
    if need_earnings:
        try:
            next_earnings = _extract_next_earnings(stock.calendar)
        except Exception:
            pass

    return {
        'ticker': disp_t,
        'symbol': symbol,
        'name': name,
        'currency': currency,
        'current_price': current_price,
        'change': change,
        'change_pct': change_pct,
        'signal': signal_text,
        'signal_type': signal_type,
        'macd_value': _last(macd),
        'signal_value': _last(sig),
        'histogram_value': _last(hist_vals),
        'rsi_value': _last(rsi),
        'rsi_overbought_since': rsi_overbought_since,
        'rsi_oversold_since':   rsi_oversold_since,
        'last_gc': last_gc,
        'last_dc': last_dc,
        'sector': sector,
        'next_earnings': next_earnings,
        'earnings_checked': need_earnings,
        'weekly_signal': weekly_signal,
        'weekly_signal_type': weekly_signal_type,
        'weekly_signal_date': weekly_signal_date,
        'next_month_label':       next_month_label,
        'next_month_macd':        next_month_macd,
        'next_month_signal_val':  next_month_sig,
        'next_month_histogram':   next_month_hist,
        'next_month_signal':      next_month_signal_text,
        'next_month_signal_type': next_month_signal_type,
        'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M'),
        'chart': {
            'dates':     all_dates,
            'close':     [round(float(x), 2) for x in hist['Close']],
            'macd':      padded(macd),
            'signal':    padded(sig),
            'histogram': padded(hist_vals),
            'rsi':       padded(rsi),
        },
        'weekly_recent': weekly_recent,
    }


# ── Googleカレンダー通知 ─────────────────────────────────────────────────────
# 月足MACDの買い(GC)・売り(DC)シグナルが新たに点灯したら、翌日の終日予定として
# Googleカレンダーに登録する。同じ「銘柄×シグナル×月」は1回だけ登録する。
# 必要な環境変数:
#   GOOGLE_SERVICE_ACCOUNT_JSON … サービスアカウントの鍵JSON（中身をそのまま）
#   GOOGLE_CALENDAR_ID          … 登録先カレンダーID（Gmailアドレス等）
GCAL_SA_JSON     = os.environ.get('GOOGLE_SERVICE_ACCOUNT_JSON', '')
GCAL_CALENDAR_ID = os.environ.get('GOOGLE_CALENDAR_ID', '')
CAL_NOTIFY_FILE  = 'cal_notified.json'
_JST             = timezone(timedelta(hours=9))
_CAL_KEEP_DAYS   = 400
_cal_lock        = threading.Lock()
_gcal_token      = {'token': None, 'exp': 0.0}


def _gcal_configured() -> bool:
    return bool(GCAL_SA_JSON and GCAL_CALENDAR_ID)


def _gcal_access_token() -> str:
    if _gcal_token['token'] and time.time() < _gcal_token['exp']:
        return _gcal_token['token']
    from google.oauth2 import service_account
    from google.auth.transport.requests import Request
    creds = service_account.Credentials.from_service_account_info(
        json.loads(GCAL_SA_JSON),
        scopes=['https://www.googleapis.com/auth/calendar.events'],
    )
    creds.refresh(Request())
    _gcal_token['token'] = creds.token
    _gcal_token['exp']   = time.time() + 50 * 60  # 有効期限1時間より少し前に更新
    return creds.token


def _gcal_create_event(summary: str, description: str, date_str: str) -> dict:
    """終日予定を作成して {'id', 'htmlLink'} を返す"""
    from urllib.parse import quote
    end = (datetime.strptime(date_str, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d')
    res = http_requests.post(
        f'https://www.googleapis.com/calendar/v3/calendars/{quote(GCAL_CALENDAR_ID, safe="")}/events',
        headers={'Authorization': f'Bearer {_gcal_access_token()}'},
        json={
            'summary': summary,
            'description': description,
            'start': {'date': date_str},
            'end':   {'date': end},
        },
        timeout=15,
    )
    if res.status_code not in (200, 201):
        raise RuntimeError(f'Calendar API HTTP {res.status_code}: {res.text[:200]}')
    ev = res.json()
    return {'id': ev.get('id'), 'htmlLink': ev.get('htmlLink')}


def _load_cal_log(profile: str = '') -> dict:
    data = None
    if SUPABASE_URL and SUPABASE_KEY:
        data = _sb_load(_pkey('cal_notified', profile))
    if not isinstance(data, dict):
        try:
            with open(_pfile(CAL_NOTIFY_FILE, profile), encoding='utf-8') as f:
                data = json.load(f)
        except Exception:
            data = None
    if not isinstance(data, dict):
        data = {}
    data.setdefault('entries', {})
    data.setdefault('last_run', None)
    return data


def _save_cal_log(log: dict, profile: str = '') -> None:
    if SUPABASE_URL and SUPABASE_KEY:
        _sb_save(_pkey('cal_notified', profile), log)
    try:
        with open(_pfile(CAL_NOTIFY_FILE, profile), 'w', encoding='utf-8') as f:
            json.dump(log, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f'[cal_notify] ローカル保存エラー: {e}')


def run_calendar_notify(profile: str = '') -> dict:
    """ウォッチリストを確認し、新しく点灯した月足シグナルを翌日の予定として登録する"""
    with _cal_lock:
        log      = _load_cal_log(profile)
        entries  = log['entries']
        wl       = load_watchlist(profile)
        metadata = load_metadata(profile)
        now      = datetime.now(_JST)
        event_date = (now + timedelta(days=1)).strftime('%Y-%m-%d')
        configured = _gcal_configured()

        def safe_fetch(t):
            try:
                return t, fetch_stock_data_cached(t), None
            except Exception as e:
                return t, None, str(e)

        fetched = []
        if wl:
            with ThreadPoolExecutor(max_workers=min(len(wl), 8)) as ex:
                fetched = list(ex.map(safe_fetch, wl))

        new_items, errors = [], []
        for t, d, err in fetched:
            if err or not d:
                errors.append(f'{t}: {err}')
                continue
            st = d.get('signal_type')
            if st not in ('buy', 'sell'):
                continue
            # get_signal は最新の月足（＝当月の未確定足）で判定するため当月で記録する。
            # (chart.dates の末尾も当月だが、取得時刻と月の境目のずれを避けるため現在時刻で決める)
            month = now.strftime('%Y-%m')
            key = f"{d['ticker']}|{st}|{month}"
            if entries.get(key, {}).get('status') == 'notified':
                continue  # 登録済み

            meta_e = metadata.get(d['ticker'], {}) if isinstance(metadata, dict) else {}
            name = (meta_e.get('custom_name') or '').strip() or d.get('name') or d['ticker']
            label = '月足GC（買い）' if st == 'buy' else '月足DC（売り）'
            entry = {
                'ticker': d['ticker'], 'name': name, 'signal_type': st,
                'signal': d.get('signal'), 'month': month,
                'price': d.get('current_price'), 'currency': d.get('currency'),
                'detected_at': now.strftime('%Y-%m-%d %H:%M'),
                'event_date': event_date,
            }
            if configured:
                try:
                    sym_ = '¥' if d.get('currency') == 'JPY' else '$'
                    ev = _gcal_create_event(
                        summary=f'【{label}】{name} ({d["ticker"]})',
                        description=(
                            f'{month} の月足MACDで{label}が点灯しました。\n'
                            f'検知時点の株価: {sym_}{d.get("current_price"):,.2f}\n'
                            f'※月足は月末まで確定しないため、月中のシグナルは消える場合があります。\n'
                            f'https://stock-macd.onrender.com/#signal'
                        ),
                        date_str=event_date,
                    )
                    entry.update(status='notified', event_id=ev['id'], html_link=ev['htmlLink'],
                                 notified_at=now.strftime('%Y-%m-%d %H:%M'))
                except Exception as e:
                    entry.update(status='error', error=str(e)[:300])
                    errors.append(f'{d["ticker"]}: {e}')
            else:
                entry['status'] = 'not_configured'
            entries[key] = entry
            new_items.append(entry)

        # 古い記録を削除
        cutoff = (now - timedelta(days=_CAL_KEEP_DAYS)).strftime('%Y-%m-%d')
        for k in [k for k, v in entries.items() if (v.get('detected_at') or '') < cutoff]:
            del entries[k]

        log['last_run'] = {
            'at': now.strftime('%Y-%m-%d %H:%M'),
            'checked': len(wl),
            'new': len(new_items),
            'notified': sum(1 for e in new_items if e.get('status') == 'notified'),
            'errors': errors[:20],
            'configured': configured,
        }
        _save_cal_log(log, profile)
        return {'last_run': log['last_run'], 'new': new_items}


# ── Routes ────────────────────────────────────────────────────────────────────

def _get_version():
    try:
        return subprocess.check_output(['git', 'rev-parse', '--short', 'HEAD'],
                                       stderr=subprocess.DEVNULL).decode().strip()
    except Exception:
        return 'unknown'

_APP_VERSION = _get_version()


@app.route('/')
def index():
    resp = make_response(render_template('index.html', app_version=_APP_VERSION))
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    return resp


@app.route('/api/watchlist', methods=['GET'])
def get_watchlist():
    profile = _req_profile()
    return jsonify({'watchlist': load_watchlist(profile)})


@app.route('/api/watchlist/all')
def get_all_stocks():
    """Fetch all watchlist stocks in parallel and return together."""
    profile = _req_profile()
    wl = load_watchlist(profile)
    if not wl:
        return jsonify({'watchlist': [], 'data': {}, 'errors': {}})

    # メタデータ(カスタム名・メモ)はプロファイル単位で1つなので、銘柄ごとに
    # 取得し直す(Supabaseへ問い合わせるたびに通信が発生する)のではなく1回だけ読み込む
    metadata = load_metadata(profile)

    def safe_fetch(ticker):
        try:
            return ticker, fetch_stock_data_cached(ticker), None
        except Exception as e:
            return ticker, None, str(e)

    data, errors = {}, {}
    with ThreadPoolExecutor(max_workers=min(len(wl), 8)) as ex:
        for ticker, result, err in ex.map(safe_fetch, wl):
            if err:
                errors[ticker] = err
            else:
                data[ticker] = enrich_with_metadata(result, profile, metadata=metadata)

    return jsonify(_sanitize_json({'watchlist': wl, 'data': data, 'errors': errors}))


@app.route('/api/watchlist', methods=['POST'])
def add_to_watchlist():
    body    = request.get_json(silent=True) or {}
    profile = _safe_profile(body.get('profile', ''))
    raw = body.get('ticker', '').strip().upper()
    if not raw:
        return jsonify({'error': 'ティッカーを入力してください'}), 400

    disp = display_ticker(normalize_ticker(raw))
    wl = load_watchlist(profile)
    if disp in wl:
        return jsonify({'error': 'すでにリストにあります'}), 400

    try:
        # 福証・札証など売買の少ない銘柄は数日約定がないこともあるため1ヶ月分で確認する
        h = yf.Ticker(normalize_ticker(disp)).history(period='1mo', interval='1d')
        if h.empty:
            return jsonify({'error': f'銘柄が見つかりません: {raw}'}), 404
    except Exception as e:
        return jsonify({'error': str(e)}), 400

    wl.append(disp)
    save_watchlist(wl, profile)
    meta = load_metadata(profile)
    auto_memo = str(body.get('memo', '')).strip()
    if disp not in meta:
        meta[disp] = {'custom_name': '', 'memo': auto_memo}
        save_metadata(meta, profile)
    elif auto_memo and not meta[disp].get('memo'):
        meta[disp]['memo'] = auto_memo
        save_metadata(meta, profile)
    return jsonify({'success': True, 'watchlist': wl})


@app.route('/api/watchlist/order', methods=['PUT'])
def reorder_watchlist():
    body    = request.get_json(silent=True) or {}
    profile = _safe_profile(body.get('profile', ''))
    new_order = body.get('order', [])
    wl = load_watchlist(profile)
    if not isinstance(new_order, list) or set(new_order) != set(wl):
        return jsonify({'error': '銘柄リストが一致しません'}), 400
    save_watchlist(new_order, profile)
    return jsonify({'success': True, 'watchlist': new_order})


@app.route('/api/watchlist/<ticker>', methods=['DELETE'])
def remove_from_watchlist(ticker):
    profile = _req_profile()
    t = ticker.upper()
    wl = load_watchlist(profile)
    if t not in wl:
        return jsonify({'error': '見つかりません'}), 404
    wl.remove(t)
    save_watchlist(wl, profile)
    return jsonify({'success': True, 'watchlist': wl})


@app.route('/api/metadata', methods=['GET'])
def get_metadata():
    profile = _req_profile()
    return jsonify(load_metadata(profile))


@app.route('/api/metadata/<ticker>', methods=['PUT'])
def update_metadata(ticker):
    body    = request.get_json(silent=True) or {}
    profile = _safe_profile(body.get('profile', ''))
    disp    = display_ticker(normalize_ticker(ticker))
    meta    = load_metadata(profile)
    entry   = meta.get(disp, {})
    if 'custom_name' in body:
        entry['custom_name'] = str(body['custom_name']).strip()
    if 'memo' in body:
        entry['memo'] = str(body['memo'])
    elif 'memo_if_empty' in body and not entry.get('memo'):
        entry['memo'] = str(body['memo_if_empty'])
    meta[disp] = entry
    save_metadata(meta, profile)
    return jsonify({'success': True, 'ticker': disp, **entry})


# ニュースタイトルの翻訳キャッシュ（原題 → {'ja', 'ts'}）。同じ記事を何度も訳さず無料枠を節約する
NEWS_TR_FILE  = 'news_translations.json'
_NEWS_TR_TTL  = 14 * 24 * 3600
_NEWS_TR_MAX  = 1000
_news_tr_cache: dict | None = None   # 初回利用時に読み込む
_news_tr_lock = threading.Lock()


def _news_tr_load() -> dict:
    """翻訳キャッシュを返す（_news_tr_lock を取得してから呼ぶ）"""
    global _news_tr_cache
    if _news_tr_cache is None:
        data = _sb_load('news_translations') if (SUPABASE_URL and SUPABASE_KEY) else None
        if not isinstance(data, dict):
            try:
                with open(NEWS_TR_FILE, encoding='utf-8') as f:
                    data = json.load(f)
            except Exception:
                data = {}
        _news_tr_cache = data
    return _news_tr_cache


def _news_tr_store(pairs: dict) -> None:
    """新しい訳をキャッシュに追加し、古いものを除いて保存する"""
    global _news_tr_cache
    now = time.time()
    with _news_tr_lock:
        cache = {**_news_tr_load(), **{t: {'ja': ja, 'ts': now} for t, ja in pairs.items()}}
        fresh = [(t, v) for t, v in cache.items() if now - v.get('ts', 0) < _NEWS_TR_TTL]
        fresh.sort(key=lambda kv: kv[1]['ts'], reverse=True)
        _news_tr_cache = dict(fresh[:_NEWS_TR_MAX])
        try:
            with open(NEWS_TR_FILE, 'w', encoding='utf-8') as f:
                json.dump(_news_tr_cache, f, ensure_ascii=False)
        except Exception as e:
            print(f'[news translate] save error: {e}')
        if SUPABASE_URL and SUPABASE_KEY:
            _sb_save('news_translations', _news_tr_cache)


def _gemini_translate(titles: list[str]) -> list[str] | None:
    """タイトルをまとめて1リクエストで訳す。全モデル失敗なら None"""
    prompt = (
        '次のJSON配列は英語の株式ニュースの見出しです。各見出しを自然な日本語に訳し、'
        '同じ順番・同じ件数の文字列のJSON配列だけを返してください。\n'
        + json.dumps(titles, ensure_ascii=False)
    )
    payload = {
        'contents': [{'parts': [{'text': prompt}]}],
        'generationConfig': {
            'maxOutputTokens': 4096, 'temperature': 0.2,
            'responseMimeType': 'application/json',
            'responseSchema': {'type': 'ARRAY', 'items': {'type': 'STRING'}},
        },
    }
    for model in GEMINI_MODELS:
        try:
            r = http_requests.post(
                f'https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent',
                headers={'x-goog-api-key': GEMINI_API_KEY}, json=payload, timeout=12)
            if r.status_code != 200:
                print(f'[news translate] {model}: HTTP {r.status_code} {r.text[:150]}')
                continue
            parts = r.json()['candidates'][0]['content']['parts']
            out = json.loads(''.join(p.get('text', '') for p in parts if not p.get('thought')))
            # 件数が違うと見出しと訳がずれるため使わない
            if (isinstance(out, list) and len(out) == len(titles)
                    and all(isinstance(x, str) and x.strip() for x in out)):
                return [x.strip() for x in out]
            print(f'[news translate] {model}: 件数または形式が不正')
        except Exception as e:
            print(f'[news translate] {model}: {type(e).__name__}')
    return None


def _translate_titles_ja(titles: list[str]) -> tuple[list[str], bool]:
    """ニュースタイトルを日本語にする。(タイトル一覧, 翻訳に失敗したか) を返す。
    日本語の見出しはそのまま、失敗した見出しは原文のまま返す。"""
    def is_english(t):
        return bool(_re.search(r'[a-zA-Z]{3,}', t)) and not _re.search(r'[ぁ-んァ-ヶ一-龠]', t)

    with _news_tr_lock:
        cache = _news_tr_load()
        done = {t: cache[t]['ja'] for t in titles if t in cache}
    todo = list(dict.fromkeys(t for t in titles if t not in done and is_english(t)))
    failed = False
    if todo:
        ja = _gemini_translate(todo) if GEMINI_API_KEY else None
        if ja:
            pairs = dict(zip(todo, ja))
            done.update(pairs)
            _news_tr_store(pairs)
        else:
            failed = True
    return [done.get(t, t) for t in titles], failed


@app.route('/api/news/<ticker>')
def stock_news(ticker: str):
    """銘柄の直近ニュースをyfinanceから取得して返す"""
    try:
        symbol = normalize_ticker(ticker)
        raw_news = yf.Ticker(symbol).news or []
        items = []
        for n in raw_news[:8]:
            content = n.get('content') or {}
            title   = content.get('title') or n.get('title', '')
            url     = (content.get('canonicalUrl') or {}).get('url') or n.get('link', '')
            pub_ts  = content.get('pubDate') or ''
            publisher = (content.get('provider') or {}).get('displayName') or n.get('publisher', '')
            if not title:
                continue
            pub_str = ''
            if pub_ts:
                try:
                    dt = datetime.fromisoformat(pub_ts.replace('Z', '+00:00'))
                    pub_str = dt.strftime('%Y-%m-%d')
                except Exception:
                    pass
            items.append({'title': title, 'url': url, 'date': pub_str, 'publisher': publisher})
        ja_titles, tr_failed = _translate_titles_ja([it['title'] for it in items])
        for it, ja in zip(items, ja_titles):
            it['title'] = ja
        return jsonify({'news': items, 'translate_failed': tr_failed})
    except Exception as e:
        return jsonify({'news': [], 'error': str(e)})


@app.route('/api/ai-comment', methods=['POST'])
def ai_comment():
    """ウォッチリスト銘柄のAI解説を生成（Google Gemini API 無料利用）"""
    if not GEMINI_API_KEY:
        return jsonify({'error': (
            'GEMINI_API_KEY が設定されていません。\n'
            'https://aistudio.google.com/app/apikey で無料取得し、'
            'Render の Environment Variables に GEMINI_API_KEY として登録してください。'
        )}), 503

    body   = request.get_json(silent=True) or {}
    ticker = body.get('ticker', '').strip()
    if not ticker:
        return jsonify({'error': 'ticker が指定されていません'}), 400

    # プロンプト構築（キャッシュヒット時もプロンプトを返すため先に構築）
    force = body.get('force', False)
    name         = body.get('name', ticker)
    signal       = body.get('signal', '')
    macd_val     = body.get('macd_value', 0)
    sig_val      = body.get('signal_value', 0)
    hist_val     = body.get('histogram_value', 0)
    price        = body.get('current_price', 0)
    change_pct   = body.get('change_pct', 0)
    currency     = body.get('currency', 'USD')
    last_gc      = body.get('last_gc') or 'なし'
    last_dc      = body.get('last_dc') or 'なし'
    is_jp        = (currency == 'JPY')
    market_label = '日本株' if is_jp else '米国株'
    price_str    = f'{price:,.0f}円' if is_jp else f'${price:.2f}'

    prompt = f"""{name}（{ticker}/{market_label}）の株価は現在{signal}（{price_str}、{change_pct:+.2f}%）です。
この銘柄の株価が上下している主な理由を、業績・ニュース・業界動向の観点から日本語で3〜4文で簡潔に説明してください。MACDやヒストグラムなどの指標値には触れず、株価の背景・要因に絞って解説してください。"""

    # キャッシュ確認（force=trueの場合はスキップ）
    cached = _ai_cache.get(ticker)
    if cached and not force and time.time() - cached['ts'] < _AI_CACHE_TTL:
        return jsonify({'comment': cached['text'], 'cached': True, 'prompt_used': prompt,
                         'fetched_at': datetime.fromtimestamp(cached['ts']).strftime('%Y-%m-%d %H:%M')})

    # 利用可能なモデルを順番に試す（404なら次のモデルへ）
    payload = {
        'contents': [{'parts': [{'text': prompt}]}],
        'generationConfig': {'maxOutputTokens': 4096, 'temperature': 0.7},
    }
    failures = {}  # モデル名 → 失敗理由（HTTPステータス or 文字列）
    for model in GEMINI_MODELS:
        url = (
            'https://generativelanguage.googleapis.com/v1beta/models/'
            f'{model}:generateContent?key={GEMINI_API_KEY}'
        )
        try:
            resp = http_requests.post(url, json=payload, timeout=30)
        except Exception as e:
            # タイムアウト等 → 次のモデルを試す（URLにAPIキーを含むため例外の本文は出さない）
            failures[model] = type(e).__name__
            print(f'[ai] {ticker} {failures[model]} (model={model}), trying next model')
            continue

        if resp.status_code == 200:
            rj = resp.json()
            candidate = (rj.get('candidates') or [{}])[0]
            parts = (candidate.get('content') or {}).get('parts') or []
            text = ''.join(p.get('text', '') for p in parts if not p.get('thought')).strip()
            finish = candidate.get('finishReason', '')
            if finish == 'MAX_TOKENS' or not text:
                # 途中で切れた、または本文が空 → 次のモデルで再試行
                failures[model] = finish or 'EMPTY'
                print(f'[ai] {ticker} {failures[model]} (model={model}), trying next model')
                continue
            now_ts = time.time()
            _ai_cache[ticker] = {'text': text, 'ts': now_ts}
            _save_ai_comments(_ai_cache)
            return jsonify({'comment': text, 'finish_reason': finish, 'model': model, 'prompt_used': prompt,
                             'fetched_at': datetime.fromtimestamp(now_ts).strftime('%Y-%m-%d %H:%M')})
        elif resp.status_code in (404, 429, 503):
            # 404=モデル未対応 / 429=制限 / 503=高負荷 → 次のモデルを試す
            failures[model] = resp.status_code
            print(f'[ai] {ticker} HTTP {resp.status_code} (model={model}): {resp.text[:150]}')
            time.sleep(1 if resp.status_code == 503 else 0.5)
            continue
        else:
            return jsonify({'error': f'Gemini API エラー ({resp.status_code}): {resp.text[:200]}'}), 502

    # 429/503 が1つでもあれば時間をおけば直る。なければ（404など）モデル指定の見直しが必要
    limited = any(v in (429, 503) for v in failures.values())
    all_gone = all(v == 404 for v in failures.values())

    # 全モデルが失敗 → キャッシュが古くても返す（保険）
    stale = _ai_cache.get(ticker)
    if stale:
        return jsonify({'comment': stale['text'], 'cached': True, 'stale': True,
                         'stale_reason': 'rate_limit' if limited else 'model_error',
                         'fetched_at': datetime.fromtimestamp(stale['ts']).strftime('%Y-%m-%d %H:%M')})
    if limited:
        return jsonify({'error': 'rate_limit', 'message': 'APIの利用制限に達しました。しばらく時間をおいてから再試行してください。'}), 429
    detail = ', '.join(f'{m}: {v}' for m, v in failures.items())
    message = ('AI解説用のGeminiモデルが提供終了しています。app.py の GEMINI_MODELS を更新してください。'
               if all_gone else 'AI解説を生成できませんでした。↻ 再取得をお試しください。')
    return jsonify({'error': 'model_error', 'message': f'{message}（{detail}）'}), 502


# 発掘スキャン名前辞書をSTOCK_NAMESにマージ
for _names in (JP_DISCOVERY_NAMES, US_DISCOVERY_NAMES):
    for _k, _v in _names.items():
        if _k not in STOCK_NAMES:
            STOCK_NAMES[_k] = _v

# ── スキャン バックグラウンドスレッド管理（プロファイル別）──────────────────
_scan_states:      dict = {}   # profile -> state dict
_scan_locks:       dict = {}   # profile -> Lock
_profile_init_lock      = threading.Lock()

def _empty_scan_state() -> dict:
    return {'status': 'idle', 'results': None, 'updated_at': 0, 'phase': '',
            'total': 0, 'done': 0, 'current': '', 'current_name': '',
            'earn_total': 0, 'earn_done': 0, 'earn_current': '', 'earn_current_name': '',
            'start_time': 0}

def _get_scan_ctx(profile: str = ''):
    """プロファイル別スキャン状態とロックを返す（初回は自動初期化）"""
    p = _safe_profile(profile)
    with _profile_init_lock:
        if p not in _scan_states:
            _scan_states[p] = _empty_scan_state()
            _scan_locks[p]  = threading.Lock()
    return _scan_states[p], _scan_locks[p]

# ── 発掘スキャン スレッド管理（JP/US共用）────────────────────────────────────
def _empty_disc_state():
    return {'status': 'idle', 'results': None, 'updated_at': 0,
            'total': 0, 'done': 0, 'current': '', 'current_name': '', 'start_time': 0}

_disc_lock  = threading.Lock()
_disc_state = {'jp': _empty_disc_state(), 'us': _empty_disc_state()}


def _load_disc_cache():
    """発掘スキャン結果をファイル/Supabaseから読み込んで _disc_state に反映"""
    loaded: dict = {}
    # Supabase 優先
    if SUPABASE_URL and SUPABASE_KEY:
        for market in ('jp', 'us'):
            data = _sb_load(f'disc_cache_{market}')
            if isinstance(data, dict) and data.get('status') == 'done':
                loaded[market] = data
    # ローカルファイルで補完
    if os.path.exists(DISC_CACHE_FILE):
        try:
            with open(DISC_CACHE_FILE, 'r', encoding='utf-8') as f:
                file_data = json.load(f)
            for market in ('jp', 'us'):
                if market not in loaded and isinstance(file_data.get(market), dict):
                    if file_data[market].get('status') == 'done':
                        loaded[market] = file_data[market]
        except Exception as e:
            print(f'[disc_cache] 読み込みエラー: {e}')
    for market, data in loaded.items():
        with _disc_lock:
            _disc_state[market].update({
                'status':     'done',
                'results':    data.get('results', {}),
                'updated_at': data.get('updated_at', 0),
                'total':      data.get('total', 0),
                'done':       data.get('total', 0),
            })
        ts = data.get('updated_at', 0)
        ts_str = datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M') if ts else '不明'
        print(f'[startup] 発掘キャッシュ({market})読み込み: {ts_str}')


def _save_disc_cache(market: str):
    """発掘スキャン結果をファイル/Supabaseに保存（それぞれ独立して実行）"""
    with _disc_lock:
        state = dict(_disc_state[market])
    cache_data = {
        'status':     'done',
        'results':    state.get('results', {}),
        'updated_at': state.get('updated_at', 0),
        'total':      state.get('total', 0),
    }
    buy_cnt = len(cache_data['results'].get('buy', []))

    # Supabase（優先・独立して実行）
    if SUPABASE_URL and SUPABASE_KEY:
        try:
            _sb_save(f'disc_cache_{market}', cache_data)
            print(f'[disc_cache] Supabase保存完了({market}): 買い{buy_cnt}件')
        except Exception as e:
            print(f'[disc_cache] Supabase保存エラー({market}): {e}')

    # ローカルファイル（独立して実行）
    try:
        existing: dict = {}
        if os.path.exists(DISC_CACHE_FILE):
            try:
                with open(DISC_CACHE_FILE, 'r', encoding='utf-8') as f:
                    existing = json.load(f)
            except Exception:
                pass
        existing[market] = cache_data
        with open(DISC_CACHE_FILE, 'w', encoding='utf-8') as f:
            json.dump(existing, f, ensure_ascii=False)
        print(f'[disc_cache] ファイル保存完了({market}): 買い{buy_cnt}件')
    except Exception as e:
        print(f'[disc_cache] ファイル保存エラー({market}): {e}')


def load_auto_scan_list():
    """Supabaseから自動取得済み値上がり銘柄リストを返す (stocks, updated_at)"""
    if SUPABASE_URL and SUPABASE_KEY:
        data = _sb_load('auto_scan_list')
        if isinstance(data, dict):
            return data.get('stocks', []), data.get('updated_at', 0)
    return [], 0


def save_auto_scan_list(stocks):
    if SUPABASE_URL and SUPABASE_KEY:
        _sb_save('auto_scan_list', {'stocks': stocks, 'updated_at': time.time()})


def fetch_next_earnings(symbol: str) -> str | None:
    """yfinance calendar から次回決算日を取得（認証を内部処理・軽量）"""
    try:
        stock = yf.Ticker(symbol)
        cal = stock.calendar
        if not cal:
            return None
        dates = cal.get('Earnings Date', [])
        if not isinstance(dates, list):
            dates = [dates] if dates else []
        today = datetime.now().date()
        for d in sorted(dates):
            try:
                # datetime.date オブジェクトの場合
                if hasattr(d, 'strftime'):
                    if d > today:
                        return d.strftime('%Y-%m-%d')
                else:
                    ts = pd.Timestamp(d)
                    if ts.tzinfo:
                        ts = ts.tz_convert(None)
                    if ts.date() > today:
                        return ts.strftime('%Y-%m-%d')
            except Exception:
                pass
        return None
    except Exception:
        return None


def fetch_top_gainers(limit=100):
    """Yahoo Finance スクリーナーで値上がり上位銘柄を取得（JP + US）"""
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        'Accept': 'application/json',
    }
    results = []
    seen = set()
    for region in ['JP', 'US']:
        try:
            r = http_requests.get(
                'https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved',
                params={
                    'scrIds': 'day_gainers',
                    'count': 60,
                    'region': region,
                    'formatted': 'false',
                    'corsDomain': 'finance.yahoo.com',
                },
                headers=headers,
                timeout=15,
            )
            quotes = r.json()['finance']['result'][0]['quotes']
            for q in quotes:
                sym = q.get('symbol', '')
                if not sym:
                    continue
                disp = display_ticker(sym)
                if disp not in seen:
                    seen.add(disp)
                    results.append(disp)
        except Exception as e:
            print(f'fetch_top_gainers [{region}] error: {e}')
    return results[:limit]


def load_scan_list(profile: str = ''):
    """デフォルト + 自動取得 + 手動追加 を重複排除してマージ"""
    custom = []
    auto_stocks = []
    key   = _pkey('scan_list', profile)
    fpath = _pfile(SCAN_LIST_FILE, profile)
    if SUPABASE_URL and SUPABASE_KEY:
        d = _sb_load(key)
        if isinstance(d, list):
            custom = d
        elif os.path.exists(fpath):
            # Supabaseが空だがローカルにデータがある → 自動同期
            try:
                with open(fpath, 'r', encoding='utf-8') as f:
                    local_d = json.load(f)
                if isinstance(local_d, list) and local_d:
                    print(f'[scan_list] Supabaseが空 → ローカルから自動同期: {local_d}')
                    _sb_save(key, local_d)
                    custom = local_d
            except Exception:
                pass
        auto_data, _ = load_auto_scan_list()
        if isinstance(auto_data, list):
            auto_stocks = auto_data
    elif os.path.exists(fpath):
        try:
            with open(fpath, 'r', encoding='utf-8') as f:
                custom = json.load(f)
        except Exception:
            pass

    default_disps = set(display_ticker(normalize_ticker(t)) for t in SCAN_STOCKS)
    seen = set(default_disps)

    extra_auto = []
    for t in auto_stocks:
        if t not in seen:
            seen.add(t)
            extra_auto.append(t)

    extra_custom = []
    for t in custom:
        if t not in seen:
            seen.add(t)
            extra_custom.append(t)

    return SCAN_STOCKS + extra_auto + extra_custom, custom


def save_scan_list(custom: list, profile: str = '') -> None:
    key   = _pkey('scan_list', profile)
    fpath = _pfile(SCAN_LIST_FILE, profile)
    sb_ok = False
    if SUPABASE_URL and SUPABASE_KEY:
        sb_ok = _sb_save(key, custom)
        if not sb_ok:
            print(f'[scan_list] Supabase保存失敗 → ローカルファイルに保存: {fpath}')
    try:
        with open(fpath, 'w', encoding='utf-8') as f:
            json.dump(custom, f, ensure_ascii=False)
    except Exception as e:
        print(f'[scan_list] ローカル保存エラー: {e}')


def _invalidate_scan_cache(profile: str = ''):
    if SUPABASE_URL and SUPABASE_KEY:
        _sb_save(_pkey('scan_cache', profile), {'results': [], 'updated_at': 0})
    state, lock = _get_scan_ctx(profile)
    with lock:
        state['status'] = 'idle'


def _is_recent_gc(last_gc, months=6):
    """last_gc (YYYY-MM形式) が直近N ヶ月以内かどうか判定"""
    if not last_gc:
        return False
    try:
        y, m = map(int, last_gc.split('-'))
        now = datetime.now()
        diff = (now.year - y) * 12 + (now.month - m)
        return 0 <= diff <= months
    except Exception:
        return False


def _run_discovery_thread(market: str):
    """発掘スキャン: JP or US の全対象銘柄（SCAN_STOCKS含む）をスキャンし3種に分類して返す"""
    if market == 'jp':
        # SCAN_STOCKS の日本株（数字ティッカー）＋ JP_DISCOVERY_STOCKS（重複排除）
        base_tickers = [t for t in SCAN_STOCKS if t.isdigit()]
        seen = set(base_tickers)
        for t in JP_DISCOVERY_STOCKS:
            dt = display_ticker(normalize_ticker(t))
            if dt not in seen:
                base_tickers.append(t)
                seen.add(dt)
        targets    = base_tickers
        disc_names = JP_DISCOVERY_NAMES
    else:
        # SCAN_STOCKS の米国株（英字ティッカー）＋ US_DISCOVERY_STOCKS（重複排除）
        base_tickers = [t for t in SCAN_STOCKS if not t.isdigit()]
        seen = set(base_tickers)
        for t in US_DISCOVERY_STOCKS:
            if t not in seen:
                base_tickers.append(t)
                seen.add(t)
        targets    = base_tickers
        disc_names = US_DISCOVERY_NAMES

    total = len(targets)

    with _disc_lock:
        _disc_state[market].update({
            'status': 'running', 'total': total, 'done': 0,
            'current': '', 'current_name': '', 'start_time': time.time(),
        })

    all_results = []
    _counter    = [0]

    def safe(t):
        name = STOCK_NAMES.get(t) or disc_names.get(t, t)
        with _disc_lock:
            _disc_state[market]['current']      = t
            _disc_state[market]['current_name'] = name
        try:
            r = scan_stock_data(t)
            if r:
                # 発掘銘柄で STOCK_NAMES 未登録の場合は disc_names を使う
                if r.get('name') == r.get('ticker'):
                    r['name'] = disc_names.get(r['ticker'], r['ticker'])
                # セクター付与
                r['sector'] = DISC_SECTORS.get(r['ticker'], '')
        except Exception:
            r = None
        with _disc_lock:
            _counter[0] += 1
            _disc_state[market]['done'] = _counter[0]
        return r

    with ThreadPoolExecutor(max_workers=5) as ex:
        for data in ex.map(safe, targets):
            if data:
                all_results.append(data)

    # メタデータ（memo）を発掘結果に反映
    meta = load_metadata()
    for r in all_results:
        entry = meta.get(r['ticker'], {})
        if entry.get('custom_name'):
            r['custom_name'] = entry['custom_name']
        r['memo'] = entry.get('memo', '')

    # 直近GC経過月数を計算するヘルパー
    def _gc_months_ago(ym_str):
        if not ym_str:
            return None
        try:
            y, m = map(int, ym_str.split('-'))
            now = datetime.now()
            return (now.year - y) * 12 + (now.month - m)
        except Exception:
            return None

    # 3種に分類（signal_typeは 'buy'/'bullish'/'bearish'/'sell'/'neutral'）
    buy, uptrend, recent_gc = [], [], []
    for r in all_results:
        st  = r.get('signal_type', '')
        gc  = r.get('last_gc') or ''
        dc  = r.get('last_dc') or ''
        n   = _gc_months_ago(gc)
        if st == 'buy':
            r['reason'] = f'今月 月足GCが成立（MACD線がシグナル線を上抜き）'
            buy.append(r)
        elif st == 'bullish':          # ← 旧コードの 'uptrend' は誤りだったバグを修正
            if gc:
                months_str = f'{n}ヶ月前' if n else gc
                r['reason'] = f'GC（{gc}）から上昇トレンド継続（{months_str}）'
            else:
                r['reason'] = 'MACD線＞シグナル線（上昇トレンド）'
            uptrend.append(r)
        elif _is_recent_gc(gc, months=6):
            months_str = f'{n}ヶ月前' if n is not None else ''
            r['reason'] = f'直近GC: {gc}（{months_str}）' if months_str else f'直近GC: {gc}'
            recent_gc.append(r)

    # 買い/上昇トレンドはセクター順→ティッカー順にソート
    def sector_key(r):
        return (r.get('sector', ''), r.get('ticker', ''))
    buy.sort(key=sector_key)
    uptrend.sort(key=sector_key)

    # 直近GCは新しい順にソート
    def gc_key(r):
        return r.get('last_gc') or ''
    recent_gc.sort(key=gc_key, reverse=True)

    results = {'buy': buy, 'uptrend': uptrend, 'recent_gc': recent_gc}
    buy_cnt = len(buy) + len(uptrend)
    print(f'[discovery:{market}] 完了: 買い/上昇={buy_cnt}, 直近GC={len(recent_gc)} / {total}銘柄')

    updated_at = time.time()
    with _disc_lock:
        _disc_state[market].update({
            'status': 'done', 'results': results,
            'updated_at': updated_at, 'done': total,
        })
    # スキャン結果をキャッシュに保存（再起動後も即表示できるよう）
    _save_disc_cache(market)


@app.route('/api/discovery', methods=['GET', 'POST'])
def discovery():
    """発掘スキャン API (market=jp|us)"""
    market = request.args.get('market', 'jp')
    if market not in ('jp', 'us'):
        return jsonify({'error': 'market は jp か us を指定してください'}), 400

    if request.method == 'POST':
        with _disc_lock:
            state = dict(_disc_state[market])
        if state['status'] == 'running':
            return jsonify({'status': 'running'})
        with _disc_lock:
            _disc_state[market] = _empty_disc_state()
            _disc_state[market]['status'] = 'running'
        t = threading.Thread(target=_run_discovery_thread, args=(market,), daemon=True)
        t.start()
        return jsonify({'status': 'running'})

    # GET: 現在の状態を返す
    with _disc_lock:
        state = dict(_disc_state[market])

    if state['status'] == 'done':
        res = state.get('results') or {}
        return jsonify(_sanitize_json({
            'status':     'done',
            'buy':        res.get('buy',       []),
            'uptrend':    res.get('uptrend',    []),
            'recent_gc':  res.get('recent_gc',  []),
            'total':      state.get('total',     0),
            'updated_at': state.get('updated_at',0),
        }))
    if state['status'] == 'running':
        return jsonify({
            'status':       'running',
            'total':        state.get('total',        0),
            'done':         state.get('done',         0),
            'current':      state.get('current',      ''),
            'current_name': state.get('current_name', ''),
            'start_time':   state.get('start_time',   0),
        })
    return jsonify({'status': 'idle'})


def _run_scan_thread(profile: str = ''):
    state, lock = _get_scan_ctx(profile)
    start_time = time.time()
    with lock:
        state.update({'phase': 'prices', 'start_time': start_time,
                      'done': 0, 'total': 0, 'current': '', 'current_name': '',
                      'earn_done': 0, 'earn_total': 0,
                      'earn_current': '', 'earn_current_name': ''})

    all_stocks, _ = load_scan_list(profile)
    total = len(all_stocks)
    with lock:
        state['total'] = total

    results = []
    _counter = [0]

    def safe(t):
        name = STOCK_NAMES.get(t, t)
        with lock:
            state['current']      = t
            state['current_name'] = name
        try:
            r = scan_stock_data(t)
        except Exception:
            r = None
        with lock:
            _counter[0] += 1
            state['done'] = _counter[0]
        return r

    with ThreadPoolExecutor(max_workers=5) as ex:
        for data in ex.map(safe, all_stocks):
            if data:
                results.append(data)

    # メタデータ（memo/custom_name）とセクター情報をスキャン結果に反映
    meta = load_metadata(profile)
    for r in results:
        entry = meta.get(r['ticker'], {})
        if entry.get('custom_name'):
            r['custom_name'] = entry['custom_name']
        r['memo']   = entry.get('memo', '')
        r['sector'] = DISC_SECTORS.get(r['ticker'], '')

    # ── フェーズ1完了: 価格/MACDデータを先に保存 ──────────────────────────────
    prices_at = time.time()
    cache_key = _pkey('scan_cache', profile)
    cache_data_p1 = {'results': results, 'updated_at': prices_at}
    if SUPABASE_URL and SUPABASE_KEY:
        _sb_save(cache_key, cache_data_p1)
    try:
        fpath_sc = _pfile(SCAN_CACHE_FILE, profile)
        with open(fpath_sc, 'w', encoding='utf-8') as f:
            json.dump(cache_data_p1, f, ensure_ascii=False)
    except Exception as e:
        print(f'[scan_cache] ローカル保存エラー(p1): {e}')
    with lock:
        state.update({'status': 'done', 'phase': 'prices_done',
                      'results': list(results), 'updated_at': prices_at,
                      'done': total})

    # ── フェーズ2: 決算日を順次取得 ───────────────────────────────────────────
    with lock:
        state['phase'] = 'cooldown'
    time.sleep(90)

    EARN_RANK = {'買い': 0, '上昇トレンド': 1, '様子見': 2, '下降トレンド': 3, '売り': 4}
    earnings_targets = sorted(results, key=lambda r: EARN_RANK.get(r.get('signal', ''), 5))[:60]
    earn_total = len(earnings_targets)
    print(f'[scan:{profile or "default"}] 決算日取得対象: {earn_total}/{len(results)}銘柄')

    with lock:
        state.update({'phase': 'earnings', 'earn_total': earn_total,
                      'earn_done': 0, 'earn_current': '', 'earn_current_name': ''})

    earnings_ok = 0
    for i, r in enumerate(earnings_targets):
        with lock:
            state['earn_done']         = i
            state['earn_current']      = r['ticker']
            state['earn_current_name'] = STOCK_NAMES.get(r['ticker'], r['ticker'])
        try:
            e = fetch_next_earnings(normalize_ticker(r['ticker']))
            r['next_earnings'] = e
            if e:
                earnings_ok += 1
        except Exception:
            pass
        gc.collect()
        _malloc_trim()
        time.sleep(2)

    print(f'[scan:{profile or "default"}] 決算日取得: {earnings_ok}/{earn_total}件')
    updated_at = time.time()
    cache_data_p2 = {'results': results, 'updated_at': updated_at}
    if SUPABASE_URL and SUPABASE_KEY:
        _sb_save(cache_key, cache_data_p2)
    try:
        fpath_sc = _pfile(SCAN_CACHE_FILE, profile)
        with open(fpath_sc, 'w', encoding='utf-8') as f:
            json.dump(cache_data_p2, f, ensure_ascii=False)
    except Exception as e:
        print(f'[scan_cache] ローカル保存エラー(p2): {e}')
    with lock:
        state.update({'status': 'done', 'phase': 'done',
                      'results': results, 'updated_at': updated_at,
                      'earn_done': earn_total})


@app.route('/api/scan')
def scan_signals():
    """スキャン状態を返す（バックグラウンドで実行してポーリング方式）"""
    profile = _req_profile()
    force   = request.args.get('force', 'false') == 'true'
    cache_key = _pkey('scan_cache', profile)
    scan_state, scan_lock = _get_scan_ctx(profile)

    # Supabase → ローカルファイルの順でキャッシュ確認
    if not force:
        cached = None
        if SUPABASE_URL and SUPABASE_KEY:
            cached = _sb_load(cache_key)
        if not (cached and time.time() - cached.get('updated_at', 0) < SCAN_CACHE_TTL):
            # Supabaseになければローカルファイルを確認
            fpath_sc = _pfile(SCAN_CACHE_FILE, profile)
            if os.path.exists(fpath_sc):
                try:
                    with open(fpath_sc, 'r', encoding='utf-8') as f:
                        local_cached = json.load(f)
                    if time.time() - local_cached.get('updated_at', 0) < SCAN_CACHE_TTL:
                        cached = local_cached
                        # ローカルにあってSupabaseにない → 同期
                        if SUPABASE_URL and SUPABASE_KEY:
                            _sb_save(cache_key, cached)
                except Exception:
                    pass
        if cached and time.time() - cached.get('updated_at', 0) < SCAN_CACHE_TTL:
            with scan_lock:
                scan_state.update({'status': 'done',
                                   'results': cached['results'],
                                   'updated_at': cached['updated_at']})
            return jsonify(_sanitize_json({'status': 'done',
                            'results': cached['results'],
                            'updated_at': cached['updated_at']}))

    # メモリ上の状態確認
    with scan_lock:
        state = dict(scan_state)

    if state['status'] == 'done' and not force:
        return jsonify(_sanitize_json({'status': 'done',
                        'results': state['results'],
                        'updated_at': state['updated_at']}))

    # バックグラウンドスレッド起動（まだ動いていない場合）
    if state['status'] != 'running':
        with scan_lock:
            scan_state['status'] = 'running'
        if force and SUPABASE_URL and SUPABASE_KEY:
            _sb_save(cache_key, {'results': [], 'updated_at': 0})
        t = threading.Thread(target=_run_scan_thread, args=(profile,), daemon=True)
        t.start()

    return jsonify({
        'status':           'running',
        'phase':            state.get('phase', ''),
        'total':            state.get('total', 0),
        'done':             state.get('done', 0),
        'current':          state.get('current', ''),
        'current_name':     state.get('current_name', ''),
        'earn_total':       state.get('earn_total', 0),
        'earn_done':        state.get('earn_done', 0),
        'earn_current':     state.get('earn_current', ''),
        'earn_current_name':state.get('earn_current_name', ''),
        'start_time':       state.get('start_time', 0),
    })


@app.route('/api/scan-list', methods=['GET'])
def get_scan_list():
    profile = _req_profile()
    all_stocks, custom = load_scan_list(profile)
    auto_stocks, auto_updated_at = load_auto_scan_list()
    return jsonify({
        'default_count':   len(SCAN_STOCKS),
        'custom':          custom,
        'auto':            auto_stocks,
        'auto_updated_at': auto_updated_at,
        'total':           len(all_stocks),
    })


@app.route('/api/auto-scan-list/refresh', methods=['POST'])
def refresh_auto_scan_list():
    """値上がり上位を取得してスキャンリストを自動更新"""
    # 除外セット：ウォッチリスト + デフォルト + 手動追加
    wl = load_watchlist()
    wl_set = set(wl)
    default_set = set(display_ticker(normalize_ticker(t)) for t in SCAN_STOCKS)
    _, custom = load_scan_list()
    custom_set = set(custom)

    gainers = fetch_top_gainers(limit=150)

    # フィルタリング（ウォッチリスト・デフォルト・手動追加は除外）
    filtered = [
        t for t in gainers
        if t not in wl_set and t not in default_set and t not in custom_set
    ][:100]

    save_auto_scan_list(filtered)
    _invalidate_scan_cache()

    auto_stocks, auto_updated_at = load_auto_scan_list()
    all_stocks, _ = load_scan_list()
    return jsonify({
        'success':         True,
        'auto':            filtered,
        'auto_updated_at': auto_updated_at,
        'count':           len(filtered),
        'total':           len(all_stocks),
    })


@app.route('/api/scan-list', methods=['POST'])
def add_to_scan_list():
    body    = request.get_json(silent=True) or {}
    profile = _safe_profile(body.get('profile', ''))
    raw     = body.get('ticker', '').strip().upper()
    if not raw:
        return jsonify({'error': 'ティッカーを入力してください'}), 400

    disp = display_ticker(normalize_ticker(raw))
    default_disps = [display_ticker(normalize_ticker(t)) for t in SCAN_STOCKS]
    _, custom = load_scan_list(profile)

    if disp in default_disps or disp in custom:
        return jsonify({'error': 'すでにスキャンリストに含まれています'}), 400

    try:
        # 福証・札証など売買の少ない銘柄は数日約定がないこともあるため1ヶ月分で確認する
        h = yf.Ticker(normalize_ticker(disp)).history(period='1mo', interval='1d')
        if h.empty:
            return jsonify({'error': f'銘柄が見つかりません: {raw}'}), 404
    except Exception as e:
        return jsonify({'error': str(e)}), 400

    custom.append(disp)
    save_scan_list(custom, profile)
    _invalidate_scan_cache(profile)

    return jsonify({'success': True, 'custom': custom, 'total': len(SCAN_STOCKS) + len(custom)})


@app.route('/api/scan-list/<ticker>', methods=['DELETE'])
def remove_from_scan_list(ticker):
    profile = _req_profile()
    disp = display_ticker(normalize_ticker(ticker.upper()))
    _, custom = load_scan_list(profile)
    if disp not in custom:
        return jsonify({'error': 'ユーザー追加銘柄にしか削除できません'}), 400
    custom.remove(disp)
    save_scan_list(custom, profile)
    _invalidate_scan_cache(profile)
    return jsonify({'success': True, 'custom': custom, 'total': len(SCAN_STOCKS) + len(custom)})


@app.route('/api/search')
def search_ticker():
    q = request.args.get('q', '').strip()
    if not q:
        return jsonify({'results': []})

    results = []
    seen = set()

    # ローカル辞書（日本語社名→ティッカー）を先に検索する。
    # Yahoo Financeの検索APIは「任天堂」のような日本語の社名にヒットしないことが多いため。
    q_lower = q.lower()
    for t, name in STOCK_NAMES.items():
        if q_lower in name.lower() or q_lower in t.lower():
            symbol = normalize_ticker(t)
            if symbol in seen:
                continue
            seen.add(symbol)
            results.append({
                'symbol':   symbol,
                'name':     name,
                'exchange': 'JPX' if is_jp_symbol(symbol) else '',
            })
            if len(results) >= 8:
                break

    try:
        res = http_requests.get(
            'https://query1.finance.yahoo.com/v1/finance/search',
            params={
                'q': q,
                'quotesCount': 8,
                'newsCount': 0,
                'enableFuzzyQuery': 'false',
                'quotesQueryId': 'tss_match_phrase_query',
            },
            headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'},
            timeout=5
        )
        quotes = res.json().get('quotes', [])
        for item in quotes:
            if item.get('quoteType') not in ('EQUITY', 'ETF'):
                continue
            symbol = item.get('symbol', '')
            if not symbol or symbol in seen or len(results) >= 8:
                continue
            seen.add(symbol)
            results.append({
                'symbol':   symbol,
                'name':     item.get('longname') or item.get('shortname') or symbol,
                'exchange': item.get('exchange', ''),
            })
    except Exception:
        pass

    return jsonify({'results': results})


@app.route('/api/stock/<ticker>')
def get_stock(ticker):
    profile = _req_profile()
    force = request.args.get('force') == '1'
    try:
        data = fetch_stock_data_cached(ticker, force=force, need_earnings=True)
        return jsonify(_sanitize_json(enrich_with_metadata(data, profile)))
    except ValueError as e:
        return jsonify({'error': str(e)}), 404
    except Exception as e:
        return jsonify({'error': f'データ取得エラー: {e}'}), 500


@app.route('/api/earnings/<ticker>')
def get_earnings(ticker):
    """決算日だけを取得する軽量エンドポイント。
    ウォッチリスト一覧の取得では決算日を取らないため、詳細パネルを開いた際に
    キャッシュ済みデータへ後から補完する用途で使う。"""
    symbol = normalize_ticker(ticker)
    next_earnings = None
    try:
        next_earnings = _extract_next_earnings(yf.Ticker(symbol).calendar)
    except Exception:
        pass

    cached = _STOCK_CACHE.get(symbol)
    if cached:
        cached[1]['next_earnings'] = next_earnings
        cached[1]['earnings_checked'] = True

    return jsonify({'next_earnings': next_earnings})


@app.route('/api/debug/orders-check')
def debug_orders_check():
    """Supabaseの注文監視データ保存状態を診断する"""
    profile = _req_profile()
    key = _pkey('orders', profile)
    result = {
        'supabase_configured': bool(SUPABASE_URL and SUPABASE_KEY),
        'key': key,
        'supabase_value': _sb_load(key) if (SUPABASE_URL and SUPABASE_KEY) else None,
        'local_file_path': _pfile(ORDERS_FILE, profile),
        'local_file_value': None,
    }
    fpath = _pfile(ORDERS_FILE, profile)
    if os.path.exists(fpath):
        try:
            with open(fpath, 'r', encoding='utf-8') as f:
                result['local_file_value'] = json.load(f)
        except Exception as e:
            result['local_file_error'] = str(e)
    return jsonify(result)


@app.route('/api/debug/watchlist-check')
def debug_watchlist_check():
    """Supabaseのウォッチリスト保存状態を診断する"""
    profile = _req_profile()
    key = _pkey('watchlist', profile)
    result = {
        'supabase_configured': bool(SUPABASE_URL and SUPABASE_KEY),
        'key': key,
        'supabase_value': None,
        'local_file_value': None,
        'local_file_path': _pfile(WATCHLIST_FILE, profile),
    }
    if SUPABASE_URL and SUPABASE_KEY:
        result['supabase_value'] = _sb_load(key)
    fpath = _pfile(WATCHLIST_FILE, profile)
    if os.path.exists(fpath):
        try:
            with open(fpath, 'r', encoding='utf-8') as f:
                result['local_file_value'] = json.load(f)
        except Exception as e:
            result['local_file_error'] = str(e)
    return jsonify(result)


@app.route('/api/debug/gemini-test')
def debug_gemini_test():
    """Gemini APIの疎通確認"""
    if not GEMINI_API_KEY:
        return jsonify({'error': 'GEMINI_API_KEY未設定'})
    results = {'key_prefix': GEMINI_API_KEY[:8] + '...', 'models': {}}
    payload = {'contents': [{'parts': [{'text': 'テスト'}]}], 'generationConfig': {'maxOutputTokens': 10}}
    for model in GEMINI_MODELS:
        url = f'https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={GEMINI_API_KEY}'
        try:
            r = http_requests.post(url, json=payload, timeout=15)
            results['models'][model] = {'status': r.status_code, 'body': r.text[:150]}
        except Exception as e:
            results['models'][model] = {'error': str(e)[:150]}
    return jsonify(results)


@app.route('/api/debug/supabase-test')
def debug_supabase_test():
    """Supabaseへの読み書きを詳細診断する"""
    if not (SUPABASE_URL and SUPABASE_KEY):
        return jsonify({'error': 'Supabase未設定'}), 400
    base = f'{SUPABASE_URL}/rest/v1/settings'
    h = _sb_headers()
    results = {'url': SUPABASE_URL, 'key_prefix': SUPABASE_KEY[:8] + '...'}

    # 1. SELECT テスト
    try:
        r = http_requests.get(base, params={'key': 'eq.__test__', 'select': 'key,value'}, headers=h, timeout=5)
        results['select'] = {'status': r.status_code, 'body': r.text[:200]}
    except Exception as e:
        results['select'] = {'error': str(e)}

    # 2. INSERT テスト
    try:
        r = http_requests.post(base, json={'key': '__test__', 'value': ['ok']}, headers=h, timeout=10)
        results['insert'] = {'status': r.status_code, 'body': r.text[:200]}
    except Exception as e:
        results['insert'] = {'error': str(e)}

    # 3. PATCH テスト
    try:
        h2 = {**h, 'Prefer': 'count=exact'}
        r = http_requests.patch(base, params={'key': 'eq.__test__'}, json={'value': ['ok2']}, headers=h2, timeout=10)
        results['patch'] = {'status': r.status_code, 'content-range': r.headers.get('Content-Range'), 'body': r.text[:200]}
    except Exception as e:
        results['patch'] = {'error': str(e)}

    # 4. SELECT で確認
    try:
        r = http_requests.get(base, params={'key': 'eq.__test__', 'select': 'value', 'order': 'id.desc', 'limit': '1'}, headers=h, timeout=5)
        results['select_after'] = {'status': r.status_code, 'body': r.text[:200]}
    except Exception as e:
        results['select_after'] = {'error': str(e)}

    # 5. DELETE でクリーンアップ
    try:
        r = http_requests.delete(base, params={'key': 'eq.__test__'}, headers=h, timeout=10)
        results['delete'] = {'status': r.status_code}
    except Exception as e:
        results['delete'] = {'error': str(e)}

    return jsonify(results)


@app.route('/api/debug/watchlist-sync', methods=['GET', 'POST'])
def debug_watchlist_sync():
    """ローカルファイルの内容をSupabaseへ強制同期する"""
    profile = _req_profile()
    key = _pkey('watchlist', profile)
    fpath = _pfile(WATCHLIST_FILE, profile)
    if not (SUPABASE_URL and SUPABASE_KEY):
        return jsonify({'error': 'Supabase未設定'}), 400
    if not os.path.exists(fpath):
        return jsonify({'error': 'ローカルファイルが存在しません'}), 404
    with open(fpath, 'r', encoding='utf-8') as f:
        wl = json.load(f)
    ok = _sb_save(key, wl)
    return jsonify({'success': ok, 'synced': wl})


@app.route('/api/debug/earnings/<ticker>')
def debug_one_earnings(ticker):
    """一時デバッグ: calendar パース確認"""
    symbol = normalize_ticker(ticker)
    result = {'symbol': symbol}
    try:
        stock = yf.Ticker(symbol)
        cal = stock.calendar
        result['cal_type']  = str(type(cal))
        result['cal_bool']  = bool(cal) if cal is not None else None
        result['cal_keys']  = list(cal.keys()) if isinstance(cal, dict) else None
        dates = cal.get('Earnings Date', []) if isinstance(cal, dict) else []
        result['dates_raw'] = str(dates)
        today = datetime.now().date()
        result['today'] = str(today)
        parsed = []
        for d in (dates if isinstance(dates, list) else [dates]):
            try:
                if hasattr(d, 'strftime'):
                    parsed.append({'val': str(d), 'future': d > today})
                else:
                    ts = pd.Timestamp(d)
                    parsed.append({'val': str(ts), 'future': ts.date() > today})
            except Exception as pe:
                parsed.append({'error': str(pe)})
        result['parsed_dates'] = parsed
        result['next_earnings'] = fetch_next_earnings(symbol)
    except Exception as e:
        result['error'] = str(e)
    return jsonify(result)


@app.route('/api/debug/scan-status')
def debug_scan_status():
    """一時デバッグ: スキャン進行フェーズとキャッシュ内の決算日を確認"""
    profile   = _req_profile()
    scan_state, scan_lock = _get_scan_ctx(profile)
    with scan_lock:
        state = dict(scan_state)

    earnings_sample = []
    earnings_count = 0
    if state.get('results'):
        for r in state['results'][:5]:
            earnings_sample.append({'ticker': r['ticker'], 'next_earnings': r.get('next_earnings')})
        earnings_count = sum(1 for r in state['results'] if r.get('next_earnings'))

    # Supabaseキャッシュも確認
    sb_earnings_count = 0
    sb_updated_at = None
    if SUPABASE_URL and SUPABASE_KEY:
        cached = _sb_load(_pkey('scan_cache', profile))
        if cached and cached.get('results'):
            sb_earnings_count = sum(1 for r in cached['results'] if r.get('next_earnings'))
            sb_updated_at = cached.get('updated_at')

    return jsonify({
        'scan_status':      state.get('status'),
        'scan_phase':       state.get('phase'),
        'memory_total':     len(state['results']) if state.get('results') else 0,
        'memory_earnings':  earnings_count,
        'memory_sample':    earnings_sample,
        'supabase_earnings': sb_earnings_count,
        'supabase_updated_at': sb_updated_at,
    })


# ── 起動時初期化 ──────────────────────────────────────────────────────────────
_ai_cache.update(_load_ai_comments())
print(f'[startup] AI解説キャッシュ読み込み: {len(_ai_cache)}件')
_load_disc_cache()  # 発掘スキャンの前回結果を復元

# ── 注文監視 API ──────────────────────────────────────────────────────────────

@app.route('/api/orders', methods=['GET'])
def get_orders():
    profile = _req_profile()
    return jsonify({'orders': load_orders(profile)})


@app.route('/api/orders', methods=['POST'])
def add_order():
    body    = request.get_json(silent=True) or {}
    profile = _safe_profile(body.get('profile', ''))
    import uuid as _uuid
    order = {
        'id':           str(_uuid.uuid4())[:8],
        'ticker':       str(body.get('ticker', '')).strip().upper(),
        'direction':    str(body.get('direction', 'buy')),   # 'buy' or 'sell'
        'target_price': float(body.get('target_price', 0)),
        'expiry_date':  str(body.get('expiry_date', '')),    # YYYY-MM-DD
        'memo':         str(body.get('memo', '')).strip(),
        'created_at':   datetime.now().strftime('%Y-%m-%d'),
    }
    if not order['ticker'] or order['target_price'] <= 0:
        return jsonify({'error': '銘柄と目標価格は必須です'}), 400
    orders = load_orders(profile)
    orders.append(order)
    save_orders(orders, profile)
    return jsonify({'success': True, 'order': order, 'orders': orders})


@app.route('/api/orders/<order_id>', methods=['DELETE'])
def delete_order(order_id):
    body    = request.get_json(silent=True) or {}
    profile = _safe_profile(body.get('profile', '') or request.args.get('profile', ''))
    orders  = [o for o in load_orders(profile) if o.get('id') != order_id]
    save_orders(orders, profile)
    return jsonify({'success': True, 'orders': orders})


@app.route('/api/calendar/notify', methods=['GET', 'POST'])
def calendar_notify():
    """新しく点灯した月足シグナルをGoogleカレンダーへ登録（定期実行・手動実行用）。
    同じ銘柄×シグナル×月は1回しか登録しないため、何度呼んでも重複しない。"""
    result = run_calendar_notify(_req_profile())
    return jsonify(_sanitize_json(result))


# ── 外部サービスの点検 ───────────────────────────────────────────────────────
# GitHub Actions が毎日 /api/health/check を呼び、問題があればジョブを失敗させて
# GitHub からメールで知らせる。結果は保存し、画面上部の警告にも使う。
HEALTH_FILE         = 'health.json'
_HEALTH_MIN_INTERVAL = 300   # 秒。連続で呼ばれても無料枠を消費しないようにする
_health_lock        = threading.Lock()
_health_last: dict | None = None


def _is_same_model(requested: str, served: str) -> bool:
    """応答したモデルが指定どおりか（-001 や -preview-xx などの版番号の違いは許容）"""
    return bool(_re.match(_re.escape(requested) + r'(-\d+|-preview)*(-\d+)*$', served or requested))


def _check_gemini() -> list[str]:
    """指定モデルの提供終了・別モデルへの転送・全滅を検出する"""
    if not GEMINI_API_KEY:
        return ['GEMINI_API_KEY が設定されていません']
    payload = {'contents': [{'parts': [{'text': 'テスト'}]}], 'generationConfig': {'maxOutputTokens': 10}}

    def probe(model):
        try:
            r = http_requests.post(
                f'https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent',
                headers={'x-goog-api-key': GEMINI_API_KEY}, json=payload, timeout=20)
            served = r.json().get('modelVersion', '') if r.status_code == 200 else ''
            return model, r.status_code, served
        except Exception as e:
            return model, type(e).__name__, ''

    with ThreadPoolExecutor(max_workers=len(GEMINI_MODELS)) as ex:
        results = list(ex.map(probe, GEMINI_MODELS))
    problems = []
    for model, status, served in results:
        if status == 404:
            problems.append(f'{model} は提供終了しています')
        elif status == 200 and not _is_same_model(model, served):
            problems.append(f'{model} は {served} に自動転送されています（終了予告の可能性）')
    # 混雑(503)や制限(429)は予備モデルが動いていれば問題としない
    if not any(status == 200 for _, status, _ in results):
        problems.append('使えるモデルがありません（' + ', '.join(f'{m}: {st}' for m, st, _ in results) + '）')
    return problems


def _check_translation() -> list[str]:
    ja = _gemini_translate(['Apple shares rise after strong earnings']) if GEMINI_API_KEY else None
    if ja and _re.search(r'[ぁ-んァ-ヶ一-龠]', ja[0]):
        return []
    return ['ニュースの見出しを日本語に翻訳できません']


def _check_prices() -> list[str]:
    problems = []
    for label, symbol in (('日本株', '7203.T'), ('米国株', 'AAPL')):
        try:
            if yf.Ticker(symbol).history(period='1mo', interval='1d').empty:
                problems.append(f'{label}の株価を取得できません')
        except Exception as e:
            problems.append(f'{label}の株価を取得できません（{type(e).__name__}）')
    return problems


def _check_supabase() -> list[str]:
    if not (SUPABASE_URL and SUPABASE_KEY):
        return ['Supabase が設定されていません']
    r = http_requests.get(f'{SUPABASE_URL}/rest/v1/settings', headers=_sb_headers(),
                          params={'select': 'key', 'limit': '1'}, timeout=10)
    return [] if r.status_code == 200 else [f'保存先に接続できません（HTTP {r.status_code}）']


def _check_calendar() -> list[str]:
    if not _gcal_configured():
        return ['Googleカレンダーが設定されていません']
    from urllib.parse import quote
    r = http_requests.get(
        f'https://www.googleapis.com/calendar/v3/calendars/{quote(GCAL_CALENDAR_ID, safe="")}/events',
        headers={'Authorization': f'Bearer {_gcal_access_token()}'},
        params={'maxResults': 1, 'fields': 'accessRole'}, timeout=15)
    if r.status_code != 200:
        return [f'Googleカレンダーに接続できません（HTTP {r.status_code}）']
    if r.json().get('accessRole') in ('none', 'freeBusyReader', 'reader'):
        return ['Googleカレンダーに書き込む権限がありません']
    return []


def _load_health() -> dict | None:
    if _health_last:
        return _health_last
    if SUPABASE_URL and SUPABASE_KEY:
        data = _sb_load('health')
        if isinstance(data, dict):
            return data
    try:
        with open(HEALTH_FILE, encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return None


def run_health_check() -> dict:
    global _health_last
    checks = [('AI解説（Gemini）', _check_gemini), ('ニュース翻訳', _check_translation),
              ('株価（Yahoo Finance）', _check_prices), ('データ保存（Supabase）', _check_supabase),
              ('カレンダー登録', _check_calendar)]

    def safe(check):
        name, fn = check
        try:
            problems = fn()
        except Exception as e:   # 例外の本文にはURLやキーが含まれ得るため型名だけ残す
            problems = [f'点検中にエラーが発生しました（{type(e).__name__}）']
        return {'name': name, 'ok': not problems, 'problems': problems}

    with _health_lock:
        if _health_last and time.time() - _health_last['ts'] < _HEALTH_MIN_INTERVAL:
            return _health_last
        with ThreadPoolExecutor(max_workers=len(checks)) as ex:
            results = list(ex.map(safe, checks))
        _health_last = {
            'ok': all(c['ok'] for c in results), 'ts': time.time(),
            'at': datetime.now(_JST).strftime('%Y-%m-%d %H:%M'), 'checks': results,
        }
        if SUPABASE_URL and SUPABASE_KEY:
            _sb_save('health', _health_last)
        try:
            with open(HEALTH_FILE, 'w', encoding='utf-8') as f:
                json.dump(_health_last, f, ensure_ascii=False)
        except Exception as e:
            print(f'[health] save error: {e}')
        return _health_last


@app.route('/api/health/check', methods=['POST'])
def health_check():
    """外部サービスを点検して結果を返す（問題があれば ok=false）"""
    return jsonify(run_health_check())


@app.route('/api/health', methods=['GET'])
def health_status():
    """前回の点検結果を返す（点検は行わない）"""
    last = _load_health()
    return jsonify({'last': last, 'stale': bool(last) and time.time() - last.get('ts', 0) > 48 * 3600})


@app.route('/api/calendar/status', methods=['GET'])
def calendar_status():
    log = _load_cal_log(_req_profile())
    return jsonify(_sanitize_json({
        'configured': _gcal_configured(),
        'last_run':   log.get('last_run'),
        'entries':    log.get('entries', {}),
    }))


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    app.run(debug=False, host='0.0.0.0', port=port, threaded=True)
