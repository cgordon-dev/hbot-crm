# NLP Module Documentation

## Overview

The NLP (Natural Language Processing) module provides comprehensive text analysis capabilities for the ClinicLead CRM system, specifically optimized for medical domain analysis and HBOT (Hyperbaric Oxygen Therapy) lead scoring.

## Components

### 1. SpaCy Medical Pipeline (`spacy_pipeline.py`)

Custom spaCy pipeline with medical domain adaptation for:
- **Medical Entity Recognition**: Conditions, treatments, procedures, anatomy
- **HBOT Terminology Detection**: Specialized keywords and phrases
- **Batch Processing**: Efficient processing of large text datasets
- **Model Persistence**: Save and load trained pipelines

**Key Features:**
- Custom entity ruler with medical patterns
- Phrase matching for HBOT terms
- Medical abbreviation handling
- Performance-optimized batch processing

**Usage Example:**
```python
from app.nlp.spacy_pipeline import get_medical_pipeline

pipeline = get_medical_pipeline()
doc = pipeline.process("Patient with diabetic foot ulcer requiring hyperbaric oxygen therapy")
entities = pipeline.extract_medical_entities(doc)
hbot_score = pipeline.calculate_hbot_relevance(doc)
```

### 2. HBOT Scoring Engine (`hbot_scoring.py`)

Sophisticated scoring system for evaluating HBOT potential:
- **Relevance Scoring**: 0-1 scale based on multiple factors
- **Specialty Matching**: Medical specialty alignment with HBOT
- **Keyword Analysis**: Treatment and condition keyword extraction
- **Lead Prioritization**: Automatic categorization (A/B/C/D/F tiers)
- **Competitive Analysis**: Market positioning assessment

**Scoring Components:**
- Specialty Score (40%): Based on medical specialty HBOT alignment
- Keyword Score (35%): HBOT-related terminology presence
- Expertise Score (20%): Depth of HBOT knowledge indicators
- Competitive Score (10%): Market advantage assessment
- NLP Score (10%): Additional language model scoring

**Usage Example:**
```python
from app.nlp.hbot_scoring import HBOTScoringEngine

scorer = HBOTScoringEngine()
result = scorer.score_text(clinic_description, metadata)
print(f"HBOT Relevance: {result.relevance_score}")
print(f"Lead Priority: {result.lead_priority}")
print(f"Recommendations: {result.recommendations}")
```

### 3. Sentiment Analysis (`sentiment_analysis.py`)

Medical review sentiment analysis with competitive intelligence:
- **Multi-level Sentiment**: 5-point scale (very positive to very negative)
- **Aspect-based Analysis**: Staff, facility, treatment, cost sentiments
- **Medical Satisfaction**: Healthcare-specific satisfaction scoring
- **Trend Analysis**: Sentiment changes over time
- **Competitive Comparison**: Cross-practice sentiment benchmarking

**Key Features:**
- Medical domain lexicon
- Aspect extraction and scoring
- Review quality assessment
- Recommendation likelihood prediction

**Usage Example:**
```python
from app.nlp.sentiment_analysis import SentimentAnalyzer

analyzer = SentimentAnalyzer()
sentiment = analyzer.analyze_review(review_text, metadata)
practice_sentiment = analyzer.analyze_practice_sentiment(reviews, practice_id)
```

### 4. Medical Text Classifier (`medical_classifier.py`)

Comprehensive medical text classification system:
- **Specialty Categorization**: 30+ medical specialties
- **Treatment Area Classification**: 8 major treatment categories
- **Condition/Procedure Extraction**: Automated medical term identification
- **Provider Type Detection**: Hospital, clinic, practice classification
- **Insurance/Payment Detection**: Accepted insurance and payment methods

**Classification Hierarchy:**
- Primary Care
- Surgical Specialties
- Medical Specialties
- Specialized Care (Wound Care, Hyperbaric Medicine)
- Rehabilitation Services

**Usage Example:**
```python
from app.nlp.medical_classifier import MedicalTextClassifier

classifier = MedicalTextClassifier()
result = classifier.classify_text(practice_description)
summary = classifier.generate_provider_summary(result)
```

### 5. Text Processing Utilities (`text_processors.py`)

Comprehensive text processing toolkit:
- **Text Cleaning**: Remove noise while preserving medical terms
- **Abbreviation Expansion**: 100+ medical abbreviations
- **Medical Stop Words**: Domain-specific filtering
- **Feature Extraction**: Text metrics and characteristics
- **Anonymization**: HIPAA-compliant PII removal

**Processing Capabilities:**
- Medical term preservation
- Measurement handling
- N-gram extraction
- Batch processing
- Text similarity calculation

**Usage Example:**
```python
from app.nlp.text_processors import TextProcessor

processor = TextProcessor()
clean_text = processor.clean_text(raw_text)
expanded = processor.expand_abbreviations(clean_text)
features = processor.extract_features(expanded)
```

### 6. Machine Learning Models (`ml_models.py`)

Lead conversion prediction and growth potential modeling:
- **Multiple Algorithms**: Random Forest, Gradient Boosting, Logistic Regression, SVM
- **Ensemble Models**: Voting classifier for improved accuracy
- **A/B Testing Framework**: Model comparison and selection
- **Feature Engineering**: 8 feature categories with 40+ features
- **Model Persistence**: Save/load trained models

**Model Features:**
- Demographic: Location, population, income levels
- Specialty: Medical focus areas, HBOT alignment
- Practice: Size, volume, provider count
- Digital: Online presence, reviews, ratings
- Operational: Insurance, contact methods
- HBOT: Relevance scores, keyword presence
- Competitive: Market analysis
- Text: NLP-derived features

**Usage Example:**
```python
from app.nlp.ml_models import LeadConversionPredictor

predictor = LeadConversionPredictor()
performance = predictor.train_model(training_data, "converted", "random_forest")
predictions = predictor.predict(new_leads, threshold=0.7)
ab_results = predictor.ab_test_models(data, "converted", "random_forest", "gradient_boosting")
```

## API Endpoints

### Text Analysis
- `POST /api/v1/nlp/analyze`: Comprehensive text analysis
- `POST /api/v1/nlp/analyze/batch`: Batch text processing

### Sentiment Analysis
- `POST /api/v1/nlp/sentiment`: Single review sentiment
- `POST /api/v1/nlp/sentiment/practice`: Aggregated practice sentiment

### HBOT Scoring
- `POST /api/v1/nlp/hbot-score`: Calculate HBOT relevance

### Medical Classification
- `POST /api/v1/nlp/classify`: Medical text classification

### ML Predictions
- `POST /api/v1/nlp/predict/lead-conversion`: Lead conversion prediction
- `GET /api/v1/nlp/models`: List available models
- `POST /api/v1/nlp/models/train`: Train new model (admin only)

## Celery Tasks

### Batch Processing
- `analyze_clinic_descriptions`: Process all clinic descriptions
- `analyze_reviews_sentiment`: Batch sentiment analysis
- `extract_medical_entities`: Entity extraction for knowledge base

### ML Tasks
- `train_lead_conversion_model`: Train ML models
- `batch_lead_scoring_predictions`: Generate predictions at scale

### Scheduled Tasks
- `periodic_nlp_analysis`: Daily processing of new data

## Performance Optimization

### Caching Strategy
- Results cached for 1 hour
- Model predictions cached
- Batch processing for efficiency

### Parallel Processing
- Thread pool for CPU-intensive operations
- Async processing for I/O operations
- Batch size optimization

### Resource Management
- Memory-efficient text processing
- Model lazy loading
- Streaming for large datasets

## Configuration

### Environment Variables
```bash
# NLP Settings
NLP_MODEL_DIR=/data/nlp_models
NLP_BATCH_SIZE=1000
NLP_CACHE_TTL=3600

# Model Settings
ML_MODEL_DIR=/data/ml_models
ML_DEFAULT_MODEL=random_forest
ML_PREDICTION_THRESHOLD=0.5
```

### spaCy Models
The system uses `en_core_web_sm` by default but can be configured for larger models:
- `en_core_web_md`: Medium model with word vectors
- `en_core_web_lg`: Large model with better accuracy

## Best Practices

### Text Preprocessing
1. Always clean text before analysis
2. Expand medical abbreviations
3. Preserve medical terminology
4. Handle measurements appropriately

### Model Training
1. Ensure sufficient training data (minimum 100 samples)
2. Use cross-validation for evaluation
3. Monitor for class imbalance
4. Regular model retraining

### API Usage
1. Use batch endpoints for multiple texts
2. Include metadata for better accuracy
3. Cache results when possible
4. Handle rate limits appropriately

### Error Handling
1. Validate input text length
2. Handle encoding issues
3. Graceful degradation for failures
4. Comprehensive logging

## Integration Examples

### Lead Scoring Workflow
```python
# 1. Analyze clinic description
nlp_result = await nlp_client.analyze_text(
    text=clinic.description,
    analysis_types=["classification", "keywords"]
)

# 2. Calculate HBOT score
hbot_result = await nlp_client.calculate_hbot_score(
    text=clinic.description,
    metadata={"specialty": clinic.specialty}
)

# 3. Predict conversion
prediction = await nlp_client.predict_lead_conversion(
    lead_data=clinic.to_dict(),
    model_name="ensemble"
)

# 4. Generate recommendations
if hbot_result.relevance_score > 0.8:
    priority = "immediate_contact"
elif prediction.probability > 0.7:
    priority = "priority_outreach"
else:
    priority = "nurture_campaign"
```

### Review Analysis Pipeline
```python
# 1. Fetch reviews
reviews = await get_clinic_reviews(clinic_id)

# 2. Analyze sentiment
sentiments = []
for review in reviews:
    sentiment = await nlp_client.analyze_sentiment(
        text=review.text,
        metadata={"rating": review.rating}
    )
    sentiments.append(sentiment)

# 3. Aggregate results
practice_sentiment = await nlp_client.analyze_practice_sentiment(
    reviews=reviews,
    practice_id=clinic_id
)

# 4. Compare with competitors
competitive_analysis = compare_sentiment_scores(
    practice_sentiment,
    competitor_sentiments
)
```

## Monitoring and Metrics

### Key Metrics
- NLP processing time per document
- Model prediction accuracy
- Cache hit rates
- API response times
- Error rates by operation

### Logging
All operations are logged with:
- Request IDs for tracing
- Processing times
- Error details
- User context

### Performance Benchmarks
- Text analysis: <100ms per document
- Batch processing: 1000 documents/minute
- Model prediction: <50ms per lead
- API response: <500ms p95

## Future Enhancements

### Planned Features
1. **Multi-language Support**: Spanish, Mandarin medical text
2. **Deep Learning Models**: BERT-based medical NER
3. **Real-time Analysis**: Streaming text processing
4. **Knowledge Graph**: Medical entity relationships
5. **Custom Model Training**: User-specific models

### Research Areas
- Transformer models for medical text
- Few-shot learning for rare conditions
- Active learning for model improvement
- Federated learning for privacy