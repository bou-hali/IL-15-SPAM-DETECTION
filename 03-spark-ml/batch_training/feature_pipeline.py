"""NLP preprocessing, feature engineering, and Spark MLlib pipeline builders."""

from __future__ import annotations

from typing import List, Literal

from pyspark.ml import Pipeline
from pyspark.ml.classification import LinearSVC, LogisticRegression, NaiveBayes
from pyspark.ml.feature import (
    CountVectorizer,
    HashingTF,
    IDF,
    RegexTokenizer,
    StopWordsRemover,
    Tokenizer,
)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TokenizerType = Literal["regex", "whitespace"]
VectorizerType = Literal["count_vectorizer", "hashing_tf"]
ClassifierAlgorithm = Literal["naive_bayes", "logistic_regression", "linear_svm"]

SUPPORTED_TOKENIZERS = ("regex", "whitespace")
SUPPORTED_VECTORIZERS = ("count_vectorizer", "hashing_tf")
SUPPORTED_ALGORITHMS = ("naive_bayes", "logistic_regression", "linear_svm")


def prepare_text_column(
    df: DataFrame,
    include_subject: bool = True,
    output_col: str = "prepared_text",
) -> DataFrame:
    """Normalize text (and optionally subject) into a clean lowercase string column.

    Safely handles NULL subjects (e.g. SMS messages) and collapses repeated whitespace
    consistently with Silver normalization so training and inference use identical inputs.
    """
    if include_subject and "subject" in df.columns:
        raw_text = F.concat_ws(
            " ",
            F.coalesce(F.col("subject"), F.lit("")),
            F.coalesce(F.col("text"), F.lit("")),
        )
    else:
        raw_text = F.coalesce(F.col("text"), F.lit(""))

    cleaned = F.lower(F.trim(F.regexp_replace(raw_text, r"\s+", " ")))
    return df.withColumn(output_col, cleaned)


def build_nlp_feature_stages(
    input_col: str = "prepared_text",
    tokenizer_type: TokenizerType = "regex",
    vectorizer_type: VectorizerType = "count_vectorizer",
    use_idf: bool = True,
    vocab_size: int = 20000,
    min_df: float = 2.0,
    num_features: int = 20000,
    min_doc_freq: int = 1,
    min_token_length: int = 2,
) -> List[object]:
    """Create Spark MLlib NLP preprocessing and TF-IDF feature engineering stages."""
    if tokenizer_type not in SUPPORTED_TOKENIZERS:
        raise ValueError(
            f"Unsupported tokenizer_type '{tokenizer_type}'. Expected one of {SUPPORTED_TOKENIZERS}."
        )
    if vectorizer_type not in SUPPORTED_VECTORIZERS:
        raise ValueError(
            f"Unsupported vectorizer_type '{vectorizer_type}'. Expected one of {SUPPORTED_VECTORIZERS}."
        )
    if vocab_size <= 0 or num_features <= 0:
        raise ValueError("vocab_size and num_features must be strictly positive.")
    if min_df < 0:
        raise ValueError("min_df must be non-negative.")

    if tokenizer_type == "regex":
        tokenizer = RegexTokenizer(
            inputCol=input_col,
            outputCol="tokens",
            pattern=r"\W+",
            toLowercase=True,
            minTokenLength=min_token_length,
        )
    else:
        tokenizer = Tokenizer(
            inputCol=input_col,
            outputCol="tokens",
        )

    stop_words_remover = StopWordsRemover(
        inputCol="tokens",
        outputCol="filtered_tokens",
    )

    raw_features_col = "raw_features" if use_idf else "features"
    if vectorizer_type == "count_vectorizer":
        vectorizer = CountVectorizer(
            inputCol="filtered_tokens",
            outputCol=raw_features_col,
            vocabSize=vocab_size,
            minDF=min_df,
        )
    else:
        vectorizer = HashingTF(
            inputCol="filtered_tokens",
            outputCol=raw_features_col,
            numFeatures=num_features,
        )

    stages: List[object] = [tokenizer, stop_words_remover, vectorizer]
    if use_idf:
        idf = IDF(
            inputCol="raw_features",
            outputCol="features",
            minDocFreq=min_doc_freq,
        )
        stages.append(idf)

    return stages


def build_classifier(
    algorithm: ClassifierAlgorithm,
    features_col: str = "features",
    label_col: str = "label_index",
    smoothing: float = 1.0,
    max_iter: int = 50,
    reg_param: float = 0.01,
    elastic_net_param: float = 0.0,
) -> object:
    """Instantiate a Spark MLlib binary classifier for spam detection."""
    if algorithm not in SUPPORTED_ALGORITHMS:
        raise ValueError(
            f"Unsupported algorithm '{algorithm}'. Expected one of {SUPPORTED_ALGORITHMS}."
        )

    if algorithm == "naive_bayes":
        return NaiveBayes(
            featuresCol=features_col,
            labelCol=label_col,
            predictionCol="prediction",
            rawPredictionCol="rawPrediction",
            probabilityCol="probability",
            smoothing=smoothing,
            modelType="multinomial",
        )

    if algorithm == "linear_svm":
        return LinearSVC(
            featuresCol=features_col,
            labelCol=label_col,
            predictionCol="prediction",
            rawPredictionCol="rawPrediction",
            maxIter=min(max_iter, 15),
            regParam=reg_param,
        )

    return LogisticRegression(
        featuresCol=features_col,
        labelCol=label_col,
        predictionCol="prediction",
        rawPredictionCol="rawPrediction",
        probabilityCol="probability",
        maxIter=max_iter,
        regParam=reg_param,
        elasticNetParam=elastic_net_param,
    )


def build_ml_pipeline(
    algorithm: ClassifierAlgorithm = "logistic_regression",
    include_subject: bool = True,
    tokenizer_type: TokenizerType = "regex",
    vectorizer_type: VectorizerType = "count_vectorizer",
    use_idf: bool = True,
    vocab_size: int = 20000,
    min_df: float = 2.0,
    num_features: int = 20000,
    min_doc_freq: int = 1,
    min_token_length: int = 2,
    smoothing: float = 1.0,
    max_iter: int = 50,
    reg_param: float = 0.01,
    elastic_net_param: float = 0.0,
) -> Pipeline:
    """Build a complete Spark MLlib Pipeline combining NLP features and classifier."""
    _ = include_subject  # Text preparation is applied explicitly via prepare_text_column
    feature_stages = build_nlp_feature_stages(
        input_col="prepared_text",
        tokenizer_type=tokenizer_type,
        vectorizer_type=vectorizer_type,
        use_idf=use_idf,
        vocab_size=vocab_size,
        min_df=min_df,
        num_features=num_features,
        min_doc_freq=min_doc_freq,
        min_token_length=min_token_length,
    )
    classifier = build_classifier(
        algorithm=algorithm,
        features_col="features",
        label_col="label_index",
        smoothing=smoothing,
        max_iter=max_iter,
        reg_param=reg_param,
        elastic_net_param=elastic_net_param,
    )
    return Pipeline(stages=[*feature_stages, classifier])
