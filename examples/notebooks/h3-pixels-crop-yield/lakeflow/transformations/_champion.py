"""The registered champion of the crop-yield forecaster, as the train, score and tiles tasks look it up.

No MLflow import here (the pipeline loads every file of `transformations/`): a task passes in its `MlflowClient`.
"""

ALIAS = "champion"
MISSING_CODE = "RESOURCE_DOES_NOT_EXIST"


def _is_missing_model(exc):
    """True where the registry says the model is not there: an HTTP 404 or the RESOURCE_DOES_NOT_EXIST code, never the wording."""
    status = getattr(exc, "get_http_status_code", None)
    try:
        if callable(status) and status() == 404:
            return True
    except Exception:  # noqa: BLE001 - an exception that cannot say its status is not a 404
        pass
    return str(getattr(exc, "error_code", "") or "") == MISSING_CODE


def _alias_version(registered_model, alias):
    """The version a registered model's `alias` names, or None. MLflow gives `aliases` as a dict (alias to version) or as a list of
    objects with `alias` and `version`."""
    aliases = getattr(registered_model, "aliases", None) or {}
    if isinstance(aliases, dict):
        return aliases.get(alias)
    return next((a.version for a in aliases if getattr(a, "alias", None) == alias), None)


def get_champion(client, model_name):
    """The model version `<model_name>@champion` names, or None where there is no model or it has no such alias. The alias is read
    from the registered model, so the answer never depends on how an error is worded; any other error is raised."""
    try:
        registered = client.get_registered_model(model_name)
    except Exception as exc:  # noqa: BLE001 - only a missing model means "none"
        if _is_missing_model(exc):
            return None
        raise
    version = _alias_version(registered, ALIAS)
    return None if version is None else client.get_model_version(model_name, str(version))


def matches_champion(tags, this_run):
    """True where every tag of this run equals the champion's: the same model, features, seasons, history, weighting, rows and RMSE."""
    return all(tags.get(k) == v for k, v in this_run.items())
