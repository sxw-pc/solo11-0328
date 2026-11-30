"""Application operations for the intake, merge, and edition desks."""
from . import edition, intake, plans, merge
from .wire import require

SCHEMA = intake.SCHEMA + plans.SCHEMA + edition.SCHEMA
HANDLERS = {
    'create-dataset': intake.create, 'add-run': intake.add_run, 'seal-dataset': intake.seal,
    'check-plan': plans.plan, 'start-merge': plans.start, 'reserve': plans.resize,
    'merge-step': merge.step, 'cancel-merge': plans.cancel,
    'grant-full': edition.permit_full, 'grant-sample': edition.permit_sample,
    'publish-edition': edition.publish, 'handoff-edition': edition.handoff,
    'adopt-edition': edition.adopt,
}


def observed(result, status):
    require(result['status'] == status, 'demo_decision_mismatch', expected=status, actual=result)
    return result
