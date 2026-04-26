"""
scripts/generate_sample_data.py

Generates 50 realistic multilingual documents for Module 3 testing.
Includes:
  - Long enough docs to PASS Ray scoring (>20 words)
  - Near-duplicate pairs to test MinHash deduplication
  - Docs containing PII (emails, phone numbers) to test scrubbing
  - Short/bad docs that FAIL scoring → go to rejected bucket
  - Mix of English and Hindi

Run: python3 scripts/generate_sample_data.py
Output: data/sample/crawl_dump.json  (replaces old file)
"""

import json
import random
import uuid
from datetime import datetime, timezone, timedelta

random.seed(42)

def ts(days_ago=0):
    dt = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return dt.isoformat()

# ── Long English docs (will PASS scoring) ─────────────────────────────────────
EN_DOCS = [
    {
        "url": "https://en.wikipedia.org/wiki/Machine_learning",
        "text": "Machine learning is a branch of artificial intelligence and computer science that focuses on the use of data and algorithms to imitate the way that humans learn, gradually improving its accuracy. Machine learning is an important component of the growing field of data science. Through the use of statistical methods, algorithms are trained to make classifications or predictions, uncovering key insights within data mining projects.",
        "language": "en", "source": "wikipedia", "word_count": 72
    },
    {
        "url": "https://en.wikipedia.org/wiki/Deep_learning",
        "text": "Deep learning is part of a broader family of machine learning methods based on artificial neural networks with representation learning. Learning can be supervised, semi-supervised or unsupervised. Deep learning architectures such as deep neural networks, recurrent neural networks, convolutional neural networks and transformers have been applied to fields including computer vision, speech recognition, natural language processing, and many more tasks.",
        "language": "en", "source": "wikipedia", "word_count": 68
    },
    {
        "url": "https://en.wikipedia.org/wiki/Natural_language_processing",
        "text": "Natural language processing is a subfield of linguistics, computer science, and artificial intelligence concerned with the interactions between computers and human language, in particular how to program computers to process and analyze large amounts of natural language data. The goal is a computer capable of understanding the contents of documents, including the contextual nuances of the language within them.",
        "language": "en", "source": "wikipedia", "word_count": 65
    },
    {
        "url": "https://arxiv.org/abs/2005.14165",
        "text": "Large language models trained on vast corpora of text have demonstrated remarkable zero-shot generalization capabilities across many tasks. We demonstrate that scaling up language models greatly improves task-agnostic, few-shot performance, sometimes becoming competitive with prior state-of-the-art fine-tuning approaches. GPT-3 has 175 billion parameters and is evaluated on over two dozen NLP datasets, as well as several novel tasks designed to test rapid adaptation to new tasks.",
        "language": "en", "source": "arxiv", "word_count": 74
    },
    {
        "url": "https://en.wikipedia.org/wiki/Transformer_(machine_learning_model)",
        "text": "A transformer is a deep learning architecture that relies on the parallel multi-head attention mechanism. The modern transformer was proposed in the 2017 paper titled Attention Is All You Need. It is based on the multi-head attention mechanism, proposed in the 2016 paper titled Attention in Neural Machine Translation. Transformers have led to major advances in natural language processing tasks such as translation, summarization, and question answering.",
        "language": "en", "source": "wikipedia", "word_count": 70
    },
    {
        "url": "https://en.wikipedia.org/wiki/Reinforcement_learning",
        "text": "Reinforcement learning is an area of machine learning concerned with how intelligent agents ought to take actions in an environment in order to maximize the notion of cumulative reward. Reinforcement learning is one of three basic machine learning paradigms, alongside supervised learning and unsupervised learning. It differs from supervised learning in not needing labelled input and output pairs to be presented, and in not needing sub-optimal actions to be explicitly corrected.",
        "language": "en", "source": "wikipedia", "word_count": 73
    },
    {
        "url": "https://en.wikipedia.org/wiki/Data_engineering",
        "text": "Data engineering is the aspect of data science that focuses on practical applications of data collection and analysis. Data engineers build systems that collect, manage, and convert raw data into usable information for data scientists and business analysts to interpret. Their ultimate goal is to make data accessible so that organizations can use it to evaluate and optimize their performance. Data engineers work across many industries and are in high demand.",
        "language": "en", "source": "wikipedia", "word_count": 71
    },
    {
        "url": "https://en.wikipedia.org/wiki/Apache_Kafka",
        "text": "Apache Kafka is a distributed event store and stream-processing platform. It is an open-source system developed by the Apache Software Foundation written in Java and Scala. The project aims to provide a unified, high-throughput, low-latency platform for handling real-time data feeds. Kafka can connect to external systems for data import and export via Kafka Connect, and provides the Kafka Streams libraries for stream processing applications.",
        "language": "en", "source": "wikipedia", "word_count": 69
    },
    {
        "url": "https://en.wikipedia.org/wiki/Apache_Spark",
        "text": "Apache Spark is an open-source unified analytics engine for large-scale data processing. Spark provides an interface for programming clusters with implicit data parallelism and fault tolerance. Originally developed at the University of California, Berkeley's AMPLab, the Spark codebase was later donated to the Apache Software Foundation, which has maintained it since. Spark provides high-level APIs in Java, Scala, Python and R, and supports a rich set of higher-level tools.",
        "language": "en", "source": "wikipedia", "word_count": 72
    },
    {
        "url": "https://en.wikipedia.org/wiki/Ray_(software)",
        "text": "Ray is an open-source unified framework for scaling AI and Python applications. Ray provides the tools to build and run distributed applications. The main Ray runtime consists of the head node and worker nodes. Ray's core distributed runtime provides simple primitives for building distributed systems. Task parallelism, actor model, and object references are the core abstractions. Ray scales from a laptop to a cluster with the same code.",
        "language": "en", "source": "wikipedia", "word_count": 68
    },
    # PII-containing docs
    {
        "url": "https://forum.example.com/post/1234",
        "text": "I was working on a machine learning project last week and ran into issues with my neural network training. If anyone can help please email me at john.doe@gmail.com or call me at +1-555-234-5678. I have tried many approaches to solve this deep learning problem involving transformer architectures and attention mechanisms but nothing seems to work correctly for my use case.",
        "language": "en", "source": "forum", "word_count": 68
    },
    {
        "url": "https://blog.example.com/ai-tutorial",
        "text": "In this tutorial we will explore how to fine-tune a large language model for text classification. Contact the author Sarah Johnson at sarah.johnson@techblog.com for questions. Her phone number is 555-987-6543. We will cover data preparation, model selection, training loop implementation, evaluation metrics, and deployment strategies for production machine learning systems.",
        "language": "en", "source": "blog", "word_count": 60
    },
    # Near-duplicate pair (same content, slightly different)
    {
        "url": "https://en.wikipedia.org/wiki/Computer_vision",
        "text": "Computer vision is an interdisciplinary field that deals with how computers can gain high-level understanding from digital images or videos. From the perspective of engineering, it seeks to understand and automate tasks that the human visual system can do. Computer vision tasks include methods for acquiring, processing, analyzing and understanding digital images, and extraction of high-dimensional data from the real world.",
        "language": "en", "source": "wikipedia", "word_count": 66
    },
    {
        "url": "https://en.wikipedia.org/wiki/Computer_vision_overview",
        "text": "Computer vision is an interdisciplinary scientific field that deals with how computers can gain high-level understanding from digital images or videos. From the perspective of engineering, it seeks to understand and automate tasks that the human visual system can do. Computer vision tasks include methods for acquiring, processing, analyzing and understanding digital images, and extraction of data from the real world in general.",
        "language": "en", "source": "wikipedia", "word_count": 66
    },
]

# ── Long Hindi docs (will PASS scoring) ───────────────────────────────────────
HI_DOCS = [
    {
        "url": "https://hi.wikipedia.org/wiki/मशीन_लर्निंग",
        "text": "मशीन लर्निंग कृत्रिम बुद्धिमत्ता का एक उपक्षेत्र है जो कंप्यूटर सिस्टम को डेटा से सीखने और अनुभव से स्वतः सुधरने में सक्षम बनाता है। यह सांख्यिकी और कंप्यूटर विज्ञान का मिश्रण है। मशीन लर्निंग एल्गोरिदम प्रशिक्षण डेटा के आधार पर एक मॉडल बनाते हैं ताकि निर्णय या भविष्यवाणी की जा सके बिना स्पष्ट रूप से प्रोग्राम किए।",
        "language": "hi", "source": "wikipedia", "word_count": 58
    },
    {
        "url": "https://hi.wikipedia.org/wiki/कृत्रिम_बुद्धिमत्ता",
        "text": "कृत्रिम बुद्धिमत्ता कंप्यूटर विज्ञान की एक शाखा है जो मशीनों को मानव बुद्धि की नकल करने में सक्षम बनाने पर ध्यान केंद्रित करती है। इसमें सीखना, तर्क करना, समस्या सुलझाना, धारणा और भाषा समझ शामिल हैं। आधुनिक कृत्रिम बुद्धिमत्ता तकनीकें स्वास्थ्य सेवा, वित्त, परिवहन और अन्य क्षेत्रों में व्यापक रूप से उपयोग की जाती हैं।",
        "language": "hi", "source": "wikipedia", "word_count": 60
    },
    {
        "url": "https://hi.wikipedia.org/wiki/डेटा_विज्ञान",
        "text": "डेटा विज्ञान एक अंतःविषय क्षेत्र है जो संरचित और असंरचित डेटा से ज्ञान और अंतर्दृष्टि निकालने के लिए वैज्ञानिक विधियों, प्रक्रियाओं, एल्गोरिदम और प्रणालियों का उपयोग करता है। डेटा विज्ञान सांख्यिकी, गणित, कंप्यूटर विज्ञान और डोमेन ज्ञान को जोड़ता है। यह बड़े डेटा सेट के विश्लेषण के लिए उन्नत विश्लेषण का उपयोग करता है।",
        "language": "hi", "source": "wikipedia", "word_count": 62
    },
    {
        "url": "https://hi.wikipedia.org/wiki/प्राकृतिक_भाषा_प्रसंस्करण",
        "text": "प्राकृतिक भाषा प्रसंस्करण भाषाविज्ञान, कंप्यूटर विज्ञान और कृत्रिम बुद्धिमत्ता का एक उपक्षेत्र है जो कंप्यूटर और मानव भाषा के बीच बातचीत से संबंधित है। इसका उद्देश्य कंप्यूटर को प्राकृतिक भाषा डेटा की बड़ी मात्रा को संसाधित और विश्लेषण करने के लिए प्रोग्राम करना है। अनुवाद, सारांशीकरण और प्रश्न उत्तर इसके प्रमुख अनुप्रयोग हैं।",
        "language": "hi", "source": "wikipedia", "word_count": 65
    },
    # Near-duplicate Hindi pair
    {
        "url": "https://hi.wikipedia.org/wiki/न्यूरल_नेटवर्क",
        "text": "कृत्रिम तंत्रिका नेटवर्क मानव मस्तिष्क से प्रेरित एक संगणकीय मॉडल है। यह परस्पर जुड़े नोड्स की परतों से बना होता है जो जानकारी को संसाधित करता है। डीप लर्निंग में कई परतों वाले तंत्रिका नेटवर्क का उपयोग किया जाता है। ये नेटवर्क छवि पहचान, भाषण पहचान और प्राकृतिक भाषा प्रसंस्करण में उत्कृष्ट प्रदर्शन करते हैं।",
        "language": "hi", "source": "wikipedia", "word_count": 60
    },
    {
        "url": "https://hi.wikipedia.org/wiki/तंत्रिका_नेटवर्क",
        "text": "कृत्रिम तंत्रिका नेटवर्क मानव मस्तिष्क की संरचना से प्रेरित एक संगणकीय मॉडल है। यह परस्पर जुड़े नोड्स की परतों से बना होता है जो जानकारी को संसाधित करता है। डीप लर्निंग में कई परतों वाले तंत्रिका नेटवर्क का उपयोग होता है। ये नेटवर्क छवि पहचान, भाषण पहचान और भाषा प्रसंस्करण में बेहतरीन प्रदर्शन करते हैं।",
        "language": "hi", "source": "wikipedia", "word_count": 60
    },
]

# ── Short/bad docs (will FAIL scoring → dead letter) ─────────────────────────
BAD_DOCS = [
    { "url": "https://example.com/short", "text": "AI is cool.", "language": "en", "source": "web", "word_count": 3 },
    { "url": "invalid_no_scheme", "text": "some text here", "language": "en", "source": "web", "word_count": 3 },
    { "url": "https://spam.com/buy", "text": "BUY NOW!!! CLICK HERE!!! LIMITED OFFER!!!", "language": "en", "source": "web", "word_count": 7 },
    { "url": "https://example.com/nav", "text": "Home About Contact Services Blog Home About Contact Services Blog Home About Contact", "language": "en", "source": "web", "word_count": 14 },
]

# ── Assemble all docs ─────────────────────────────────────────────────────────
all_docs = []

for i, doc in enumerate(EN_DOCS + HI_DOCS):
    all_docs.append({
        "doc_id": str(uuid.uuid4()),
        "url": doc["url"],
        "language": doc["language"],
        "source": doc["source"],
        "text": doc["text"],
        "word_count": doc["word_count"],
        "crawl_timestamp": ts(days_ago=random.randint(0, 7)),
    })

for doc in BAD_DOCS:
    all_docs.append({
        "doc_id": str(uuid.uuid4()),
        "url": doc["url"],
        "language": doc["language"],
        "source": doc["source"],
        "text": doc["text"],
        "word_count": doc["word_count"],
        "crawl_timestamp": ts(days_ago=0),
    })

random.shuffle(all_docs)

import os
os.makedirs(os.path.expanduser("~/Desktop/data/sample"), exist_ok=True)
out_path = os.path.expanduser("~/Desktop/data/sample/crawl_dump.json")

with open(out_path, "w", encoding="utf-8") as f:
    json.dump(all_docs, f, ensure_ascii=False, indent=2)

print(f"Generated {len(all_docs)} documents → {out_path}")
print(f"  EN docs  : {sum(1 for d in all_docs if d['language']=='en' and d['word_count']>=20)}")
print(f"  HI docs  : {sum(1 for d in all_docs if d['language']=='hi')}")
print(f"  Bad docs : {sum(1 for d in all_docs if d['word_count']<20)}")
print(f"  PII docs : 2 (email + phone numbers embedded)")
print(f"  Near-dup pairs: 2 (EN computer vision + HI neural network)")
