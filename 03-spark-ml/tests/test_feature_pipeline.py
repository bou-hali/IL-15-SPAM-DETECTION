"""Unit tests for Phase 2 NLP preprocessing and Spark MLlib pipelines (no training data)."""

from __future__ import annotations

import pytest
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.feature import (
    CountVectorizer,
    HashingTF,
    IDF,
    RegexTokenizer,
    StopWordsRemover,
    Tokenizer,
)

from batch_training.feature_pipeline import (
    build_classifier,
    build_ml_pipeline,
    build_nlp_feature_stages,
    prepare_text_column,
)
from configs.ml_config import EXPECTED_SILVER_SCHEMA


def test_prepare_text_column_adds_prepared_text_on_empty_silver_schema(spark):
    """Verify prepare_text_column handles EXPECTED_SILVER_SCHEMA without fake rows."""
    empty_df = spark.createDataFrame([], schema=EXPECTED_SILVER_SCHEMA)
    prepared = prepare_text_column(empty_df, include_subject=True)

    assert "prepared_text" in prepared.columns
    assert prepared.schema["prepared_text"].dataType.simpleString() == "string"

    no_subject_df = empty_df.drop("subject")
    prepared_no_sub = prepare_text_column(no_subject_df, include_subject=True)
    assert "prepared_text" in prepared_no_sub.columns


def test_build_nlp_feature_stages_count_vectorizer_and_idf():
    """Verify RegexTokenizer -> StopWordsRemover -> CountVectorizer -> IDF stage wiring."""
    stages = build_nlp_feature_stages(
        input_col="prepared_text",
        tokenizer_type="regex",
        vectorizer_type="count_vectorizer",
        use_idf=True,
        vocab_size=10000,
        min_df=2.0,
    )

    assert len(stages) == 4
    assert isinstance(stages[0], RegexTokenizer)
    assert isinstance(stages[1], StopWordsRemover)
    assert isinstance(stages[2], CountVectorizer)
    assert isinstance(stages[3], IDF)

    assert stages[0].getInputCol() == "prepared_text"
    assert stages[0].getOutputCol() == "tokens"
    assert stages[1].getInputCol() == "tokens"
    assert stages[1].getOutputCol() == "filtered_tokens"
    assert stages[2].getInputCol() == "filtered_tokens"
    assert stages[2].getOutputCol() == "raw_features"
    assert stages[3].getInputCol() == "raw_features"
    assert stages[3].getOutputCol() == "features"


def test_build_nlp_feature_stages_whitespace_tokenizer_and_hashing_tf_without_idf():
    """Verify Tokenizer -> StopWordsRemover -> HashingTF stage wiring when IDF is disabled."""
    stages = build_nlp_feature_stages(
        tokenizer_type="whitespace",
        vectorizer_type="hashing_tf",
        use_idf=False,
        num_features=4096,
    )

    assert len(stages) == 3
    assert isinstance(stages[0], Tokenizer)
    assert isinstance(stages[1], StopWordsRemover)
    assert isinstance(stages[2], HashingTF)
    assert stages[2].getOutputCol() == "features"
    assert stages[2].getNumFeatures() == 4096


@pytest.mark.parametrize(
    ("algorithm", "expected_cls"),
    [
        ("naive_bayes", NaiveBayes),
        ("logistic_regression", LogisticRegression),
    ],
)
def test_build_ml_pipeline_for_supported_classifiers(algorithm, expected_cls):
    """Verify end-to-end Pipeline construction for NaiveBayes and LogisticRegression."""
    pipeline = build_ml_pipeline(algorithm=algorithm)

    assert isinstance(pipeline, Pipeline)
    stages = pipeline.getStages()
    assert len(stages) == 5
    classifier = stages[-1]
    assert isinstance(classifier, expected_cls)
    assert classifier.getLabelCol() == "label_index"
    assert classifier.getFeaturesCol() == "features"
    assert classifier.getPredictionCol() == "prediction"
    assert classifier.getProbabilityCol() == "probability"


def test_pipeline_builder_rejects_invalid_arguments():
    """Verify explicit ValueError on unsupported algorithm, tokenizer, or vectorizer."""
    with pytest.raises(ValueError, match="Unsupported algorithm"):
        build_classifier("svm")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="Unsupported tokenizer_type"):
        build_nlp_feature_stages(tokenizer_type="unknown")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="Unsupported vectorizer_type"):
        build_nlp_feature_stages(vectorizer_type="tfidf_bad")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="strictly positive"):
        build_nlp_feature_stages(vocab_size=0)


@pytest.mark.parametrize("algorithm", ["naive_bayes", "logistic_regression"])
def test_ml_pipeline_fit_and_transform_on_isolated_synthetic_fixture(spark, algorithm):
    """Verify Pipeline.fit() and PipelineModel.transform() end-to-end on an isolated unit fixture."""
    rows = [
        ("win free prize cash urgent", 1.0),
        ("free entry win cash prize", 1.0),
        ("urgent prize claim free now", 1.0),
        ("call free cash prize urgent", 1.0),
        ("meeting schedule tomorrow office", 0.0),
        ("attached project schedule review", 0.0),
        ("lunch meeting tomorrow afternoon", 0.0),
        ("review project report attached", 0.0),
    ]
    df = spark.createDataFrame(rows, schema=["prepared_text", "label_index"])

    pipeline = build_ml_pipeline(algorithm=algorithm, min_df=1.0, vocab_size=500)
    fitted_model = pipeline.fit(df)
    scored = fitted_model.transform(df)

    collected = scored.select("prediction", "rawPrediction", "probability").collect()
    assert len(collected) == 8
    for row in collected:
        assert row["prediction"] in (0.0, 1.0)
        probs = row["probability"].toArray()
        assert len(probs) == 2
        assert abs(float(probs[0] + probs[1]) - 1.0) < 1e-6
