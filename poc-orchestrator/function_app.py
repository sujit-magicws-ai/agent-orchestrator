import azure.functions as func
import azure.durable_functions as df

app = df.DFApp(http_auth_level=func.AuthLevel.ANONYMOUS)

# --- Phase A: Entity + HTTP triggers ---
from entities.persona_entity import bp as entity_bp
from triggers.http_triggers import bp as triggers_bp

app.register_functions(entity_bp)
app.register_functions(triggers_bp)

# --- Phase B: Activities + Pipeline orchestration ---
from activities.agents import bp as agents_bp
from orchestrations.pipeline import bp as pipeline_bp

app.register_functions(agents_bp)
app.register_functions(pipeline_bp)

# --- Phase C: Dispatcher orchestration ---
from orchestrations.dispatcher import bp as dispatcher_bp

app.register_functions(dispatcher_bp)

# --- Phase D: Bug #497 test variants ---
from orchestrations.pipeline_bug_test import bp as bug_test_bp

app.register_functions(bug_test_bp)
