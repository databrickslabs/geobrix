"""The registered champion of the crop-yield forecaster, as the train, score and tiles tasks look it up.

No MLflow import here (the pipeline loads every file of `transformations/`): a task passes in its `MlflowClient`.
"""

ALIAS = "champion"
MISSING_CODES = ("RESOURCE_DOES_NOT_EXIST", "NOT_FOUND")


def is_missing(exc):
    """True where `exc` says the model or its alias is not there (any other error, a refused read for one, is a real failure)."""
    text = str(exc).lower()
    return str(getattr(exc, "error_code", "") or "") in MISSING_CODES or "not found" in text or "does not exist" in text


def get_champion(client, model_name):
    """The model version `<model_name>@champion` names, or None where there is no model or no alias yet."""
    try:
        return client.get_model_version_by_alias(model_name, ALIAS)
    except Exception as exc:  # noqa: BLE001 - only a missing model or alias means "none"
        if is_missing(exc):
            return None
        raise


def matches_champion(tags, this_run):
    """True where every tag of this run equals the champion's: the same model, features, seasons, history, weighting, rows and RMSE."""
    return all(tags.get(k) == v for k, v in this_run.items())
