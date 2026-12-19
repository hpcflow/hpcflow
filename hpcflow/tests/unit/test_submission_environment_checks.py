"""Submission preflight uses saved definitions and never provisions environments."""

from unittest.mock import Mock

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.environments import checks
from hpcflow.sdk.environments.provisioners import UVProvisioner
from hpcflow.sdk.submission.submission import Submission


def test_unsupported_environment_is_reported():
    environment = hf.Environment(name="manual", setup=["module load solver"])
    with pytest.warns(UserWarning, match="No runtime check"):
        report = checks.check_environment(hf, environment)
    assert report["status"] == "unchecked"


def test_empty_environment_needs_no_probe():
    report = checks.check_environment(hf, hf.Environment(name="empty"))
    assert report["status"] == "not-required"


def test_python_failure_is_not_a_successful_preflight(monkeypatch):
    environment = hf.Environment(
        name="broken", executables=[hf.Executable(label="python_script", instances=[])]
    )
    probe = Mock(side_effect=FileNotFoundError("missing python"))
    monkeypatch.setattr(checks, "check_python_environment", probe)
    with pytest.raises(checks.EnvironmentCheckError, match="broken.*missing python"):
        checks.check_environment(hf, environment)
    assert probe.call_args.kwargs["environment"] is environment


def test_provisioner_check_uses_saved_definition(monkeypatch):
    provider = Mock()
    provider.identity.return_value = {"class": "custom", "version": "1"}
    provider.check.return_value = {"solver": "ready"}
    create = Mock(return_value=provider)
    monkeypatch.setattr(checks, "create_implementation", create)
    environment = hf.Environment(
        name="saved",
        provisioning={
            "installation": {
                "method": "custom",
                "definition": {"type": "solver"},
                "implementation": provider.identity(),
            }
        },
    )
    report = checks.check_environment(hf, environment)
    assert report["status"] == "passed"
    assert create.call_args.args[-1] == {"type": "solver"}
    provider.check.assert_called_once_with(environment)
    provider.install.assert_not_called()
    provider.identity.return_value = {"class": "changed", "version": "2"}
    with pytest.raises(checks.EnvironmentCheckError, match="provisioner differs"):
        checks.check_environment(hf, environment)


@pytest.mark.parametrize(
    "saved", [None, {}, {"class": "other.Provisioner", "version": "1"}]
)
def test_missing_or_mismatched_identity_stops_before_runtime_check(saved, monkeypatch):
    provider = UVProvisioner(hf, "python", {}, {})
    probe = Mock()
    monkeypatch.setattr(UVProvisioner, "check", probe)
    environment = hf.Environment(
        name="python",
        provisioning={
            "installation": {
                "method": "uv",
                "definition": {},
                "implementation": saved,
            }
        },
    )
    with pytest.raises(checks.EnvironmentCheckError, match="saved:.*installed:"):
        checks.check_environment(hf, environment)
    probe.assert_not_called()


def test_uv_check_probes_imports_and_editables_without_installing(monkeypatch):
    import hpcflow.sdk.environments.provisioners.uv as uv
    from hpcflow.sdk.environment_checks import PythonEnvironmentCheck

    provider = UVProvisioner(
        hf,
        "python",
        {},
        {
            "check_imports": ["formable"],
            "verify_application": False,
        },
    )
    environment = hf.Environment(
        name="python",
        provisioning={
            "installation": {
                "editable_sources": [{"package": "formable", "path": "/source/formable"}],
            }
        },
    )
    probe = Mock(
        return_value=PythonEnvironmentCheck(
            "python",
            None,
            "bash",
            "/python",
            "3.12",
            None,
            None,
            None,
            ("formable",),
        )
    )
    monkeypatch.setattr(uv, "check_python_environment", probe)
    monkeypatch.setattr(provider, "get_uv", Mock(side_effect=AssertionError("download")))
    provider.check(environment)
    assert probe.call_args.kwargs["modules"] == ["formable"]
    assert probe.call_args.kwargs["require_application"] is False
    assert probe.call_args.kwargs["expected_editable_sources"] == {
        "formable": "/source/formable"
    }


@pytest.fixture
def saved_submission(tmp_path, reload_template_components):
    environment = hf.Environment(name="preflight", setup=["echo saved"])
    hf.envs.add_object(environment)
    schema = hf.TaskSchema(
        objective="preflight",
        actions=[
            hf.Action(
                environments=[hf.ActionEnvironment(environment=environment.name)],
                commands=[hf.Command(command="echo test")],
            )
        ],
    )
    workflow = hf.Workflow.from_template(
        hf.WorkflowTemplate(name="preflight", tasks=[hf.Task(schema=schema)]),
        path=tmp_path,
    )
    submission = workflow.add_submission()
    assert submission is not None
    return workflow, submission, schema


def test_submission_checks_saved_environment_once(saved_submission, monkeypatch):
    workflow, submission, _ = saved_submission
    # Reopening exercises the persisted snapshot, independently of app.envs.
    reopened = hf.Workflow(workflow.path).submissions[submission.index]
    probe = Mock(return_value={"status": "passed"})
    monkeypatch.setattr(checks, "check_environment", probe)
    reports = reopened.check_environments(quiet=True)
    assert len(reports) == 1
    assert tuple(probe.call_args.args[1].setup) == ("echo saved",)


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("broken", [False, True])
def test_workflow_preflight_finishes_before_any_submission(
    saved_submission,
    monkeypatch,
    enabled,
    broken,
):
    workflow, submission, schema = saved_submission
    workflow.add_task(hf.Task(schema=schema))
    workflow.add_submission()
    events = []

    def check(self, quiet=False, warn_on_validation_failure=()):
        events.append(("check", self.index))
        if self.index == 1 and broken:
            raise checks.EnvironmentCheckError("broken second environment")

    def submit(self, **kwargs):
        events.append(("submit", self.index))
        return []

    monkeypatch.setattr(Submission, "check_environments", check)
    monkeypatch.setattr(Submission, "submit", submit)
    if enabled and broken:
        with pytest.raises(checks.EnvironmentCheckError, match="second environment"):
            workflow.submit(check_envs=True, status=False, quiet=True, ignore_errors=True)
        assert events == [("check", 0), ("check", 1)]
    else:
        workflow.submit(check_envs=enabled, status=False, quiet=True)
        expected = [("check", 0), ("check", 1)] if enabled else []
        assert events == [*expected, ("submit", 0), ("submit", 1)]


@pytest.mark.parametrize("configured", [False, True])
def test_workflow_submit_defaults_follow_config(saved_submission, monkeypatch, configured):
    workflow, _, schema = saved_submission
    workflow.add_task(hf.Task(schema=schema))
    events = []

    def check(self, quiet=False, warn_on_validation_failure=()):
        events.append(("check", self.index))

    monkeypatch.setattr(Submission, "check_environments", check)
    monkeypatch.setattr(Submission, "submit", lambda self, **kwargs: [])
    updates = {"check_envs": configured, "record_env_versions": configured}
    with hf.config._with_updates(updates):
        new_sub = workflow.add_submission()
        workflow.submit(status=False, quiet=True)
    assert new_sub is not None
    assert new_sub.record_env_versions is configured
    assert events == ([("check", 0), ("check", 1)] if configured else [])


def test_direct_submission_flag_checks_before_scheduler_probe(
    saved_submission, monkeypatch
):
    _, submission, _ = saved_submission
    probe = Mock(side_effect=checks.EnvironmentCheckError("not ready"))
    monkeypatch.setattr(submission, "check_environments", probe)
    with pytest.raises(checks.EnvironmentCheckError, match="not ready"):
        submission.submit(status=None, check_envs=True, ignore_errors=True)
    probe.assert_called_once_with(quiet=False)
