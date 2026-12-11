from __future__ import annotations

import os
import shutil
from glob import glob

import requests

from airflow.sdk import dag, task, Variable, get_current_context
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

DAG_ID = "validation_checks"

MERGED_FOR_VALIDATION_TTL = "spreadsheets_merged_for_validation.ttl"

LAST_SUCCESSFUL_MERGE_RUN_VARIABLE_NAME = "matwerk_last_successful_merge_run"
LAST_SUCCESSFUL_VALIDATED_RUN_VARIABLE_NAME = "matwerk_last_successful_validated_run"
LAST_SUCCESSFUL_REASON_RUN_VARIABLE_NAME = "matwerk_last_successful_reason_run"
# Inputs produced by other DAGs
ASSERTED_TTL = "spreadsheets_asserted.ttl"
INFERENCES_FILE = "spreadsheets_inferences.ttl"

DEFAULT_ARTIFACT = "spreadsheets"

# Which SHACL shapes apply to which source.

SHAPES_BY_ARTIFACT: dict[str, tuple[str, ...] | None] = {
    "spreadsheets": None,
    "zenodo": (
        "publication.ttl", "dataset.ttl",
        "shape1.ttl", "shape2.ttl", "shape3.ttl", "shape4.ttl",
        "shape5.ttl", "shape7.ttl", "shape8.ttl", "shape9.ttl",
    ),
    "pmd": (
        "dataset.ttl", "material.ttl",
        "shape1.ttl", "shape2.ttl", "shape3.ttl", "shape4.ttl",
        "shape5.ttl", "shape7.ttl", "shape8.ttl", "shape9.ttl",
    ),
    "endpoints": (
        "sparql-endpoint.ttl", "dataportal.ttl",
        "shape1.ttl", "shape2.ttl", "shape3.ttl", "shape4.ttl",
        "shape5.ttl", "shape7.ttl", "shape8.ttl", "shape9.ttl",
    ),
}
# A source not listed above gets the source-agnostic shapes only, rather than
# everything -- a new harvester should not fail on the workbook's rules before
# anyone has decided which of them it ought to meet.
GENERIC_SHAPES = ("shape1.ttl", "shape2.ttl", "shape3.ttl", "shape4.ttl",
                  "shape5.ttl", "shape7.ttl", "shape8.ttl", "shape9.ttl")


def shapes_for(artifact: str, available: list[str]) -> list[str]:
    if artifact == DEFAULT_ARTIFACT:
        return available
    wanted = SHAPES_BY_ARTIFACT.get(artifact, GENERIC_SHAPES)
    if wanted is None:
        return available
    return [s for s in available if s in wanted]

@dag(
    schedule=None,
    catchup=False,
    dag_id=DAG_ID,
    tags=["matwerk"],
)
def validation_checks():

    @task
    def init_data_dir(ti=None):
        ctx = get_current_context()
        run_id = ctx["dag_run"].run_id

        conf = (ctx["dag_run"].conf or {})
        artifact = conf.get("artifact", DEFAULT_ARTIFACT)

        target_run_dir = conf.get("target_run_dir")

        if target_run_dir:
            data_dir = target_run_dir
            os.makedirs(data_dir, exist_ok=True)
        else:
            data_dir = os.path.join(
                Variable.get("matwerk_sharedfs"),
                "runs",
                ctx["dag"].dag_id,
                run_id,
            )
            os.makedirs(data_dir, exist_ok=True)

        os.makedirs(os.path.join(data_dir, "_shapes"), exist_ok=True)
        os.makedirs(os.path.join(data_dir, "validation", "robot_verify"), exist_ok=True)
        os.makedirs(os.path.join(data_dir, "validation", "shacl"), exist_ok=True)

        ti.xcom_push(key="datadir", value=data_dir)
        ti.xcom_push(key="artifact", value=artifact)
        print("Validation run dir:", data_dir)

        asserted_ttl = conf.get("asserted_ttl", ASSERTED_TTL)
        asserted_source_dir = conf.get("asserted_source_dir", "")

        inferences_ttl = conf.get("inferences_ttl", INFERENCES_FILE)
        reason_source_dir = conf.get("reason_source_dir", "")

        merged_for_validation_ttl = (
            MERGED_FOR_VALIDATION_TTL
            if artifact == DEFAULT_ARTIFACT
            else f"{artifact}_merged_for_validation.ttl"
        )

        ti.xcom_push(key="asserted_ttl", value=asserted_ttl)
        ti.xcom_push(key="asserted_source_dir", value=asserted_source_dir)
        ti.xcom_push(key="inferences_ttl", value=inferences_ttl)
        ti.xcom_push(key="reason_source_dir", value=reason_source_dir)
        ti.xcom_push(key="merged_for_validation_ttl", value=merged_for_validation_ttl)



    @task
    def pull_merge_reason_output(ti=None):

        data_dir = ti.xcom_pull(task_ids="init_data_dir", key="datadir")

        asserted_ttl = ti.xcom_pull(task_ids="init_data_dir", key="asserted_ttl") or ASSERTED_TTL
        asserted_source_dir = ti.xcom_pull(task_ids="init_data_dir", key="asserted_source_dir") or ""

        if asserted_source_dir:
            src_dir = asserted_source_dir
        else:
            src_dir = Variable.get(LAST_SUCCESSFUL_MERGE_RUN_VARIABLE_NAME)

        src_ttl = os.path.join(src_dir, asserted_ttl)
        dst_ttl = os.path.join(data_dir, asserted_ttl)

        if not os.path.exists(src_ttl) or os.path.getsize(src_ttl) == 0:
            raise AirflowFailException(f"Missing/empty asserted TTL: {src_ttl}")

        if os.path.abspath(src_ttl) != os.path.abspath(dst_ttl):
            shutil.copyfile(src_ttl, dst_ttl)
        else:
            print("Asserted TTL already in place, skipping copy:", src_ttl)

        source_run_id = os.path.basename(src_dir.rstrip("/"))
        ti.xcom_push(key="source_merge_dir", value=src_dir)
        ti.xcom_push(key="source_merge_run_id", value=source_run_id)

        print("Copied asserted TTL:", src_ttl, "->", dst_ttl)
        print("Source asserted run_id:", source_run_id)

        artifact = ti.xcom_pull(task_ids="init_data_dir", key="artifact")
        inferences_ttl = ti.xcom_pull(task_ids="init_data_dir", key="inferences_ttl") or INFERENCES_FILE
        reason_source_dir = ti.xcom_pull(task_ids="init_data_dir", key="reason_source_dir") or ""

        if reason_source_dir:
            src_reason_dir = reason_source_dir
        else:
            namespaced_key = f"{LAST_SUCCESSFUL_REASON_RUN_VARIABLE_NAME}__{artifact}"
            try:
                src_reason_dir = Variable.get(namespaced_key)
            except Exception:
                src_reason_dir = Variable.get(LAST_SUCCESSFUL_REASON_RUN_VARIABLE_NAME)

        src_inf = os.path.join(src_reason_dir, inferences_ttl)
        dst_inf = os.path.join(data_dir, inferences_ttl)

        if not os.path.exists(src_inf) or os.path.getsize(src_inf) == 0:
            raise AirflowFailException(f"Missing/empty inferences TTL: {src_inf}")

        if os.path.abspath(src_inf) != os.path.abspath(dst_inf):
            shutil.copyfile(src_inf, dst_inf)
        else:
            print("Inferences TTL already in place, skipping copy:", src_inf)

        source_run_id = os.path.basename(src_reason_dir.rstrip("/"))
        ti.xcom_push(key="source_reason_dir", value=src_reason_dir)
        ti.xcom_push(key="source_reason_run_id", value=source_run_id)

        print("Copied reason output:", src_inf, "->", dst_inf)
        print("Source reason run_id:", source_run_id)

    # -----------------------------
    # Fetch SHACL + SPARQL shapes
    # -----------------------------
    @task
    def fetch_shapes(ti=None):
        data_dir = ti.xcom_pull(task_ids="init_data_dir", key="datadir")
        shapes_dir = os.path.join(data_dir, "_shapes")

        api = "https://api.github.com/repos/ISE-FIZKarlsruhe/matwerk/contents/shapes?ref=main"
        items = requests.get(api).json()

        for it in items:
            if it.get("type") != "file":
                continue
            name = it.get("name", "")
            dl = it.get("download_url", "")
            if not name or not dl:
                continue
            out = os.path.join(shapes_dir, name)
            r = requests.get(dl)
            r.raise_for_status()
            with open(out, "wb") as f:
                f.write(r.content)

        shape_files = sorted([os.path.basename(p) for p in glob(os.path.join(shapes_dir, "*.ttl"))])
        sparql_files = sorted([os.path.basename(p) for p in glob(os.path.join(shapes_dir, "*.sparql"))])

        print("Downloaded SHACL shapes:", shape_files)
        print("Downloaded SPARQL queries:", sparql_files)

        ti.xcom_push(key="shape_files", value=shape_files)
        ti.xcom_push(key="sparql_files", value=sparql_files)

    # -----------------------------
    # ROBOT merge asserted + inferences
    # -----------------------------
    def robotMergeForValidationCmdTemplate() -> str:
        ROBOT = "{{ var.value.robotcmd }}"
        DATA_DIR = "DATA_DIR"
        XCOM_DATADIR = '{{ ti.xcom_pull(task_ids="init_data_dir", key="datadir") }}'

        asserted_name = '{{ ti.xcom_pull(task_ids="init_data_dir", key="asserted_ttl") }}'
        inferences_name = '{{ ti.xcom_pull(task_ids="init_data_dir", key="inferences_ttl") }}'
        merged_name = '{{ ti.xcom_pull(task_ids="init_data_dir", key="merged_for_validation_ttl") }}'

        asserted = os.path.join(DATA_DIR, asserted_name)
        inferences = os.path.join(DATA_DIR, inferences_name)
        merged = os.path.join(DATA_DIR, merged_name)

        # download ontology into the run dir and include it in merge
        ontology_url = "{{ var.value.matwerk_ontology }}"
        ontology_path = os.path.join(DATA_DIR, "ontology.owl")

        cmd = (
            f"curl -fsSL '{ontology_url}' -o '{ontology_path}'\n"
            # merge asserted + inferences + ontology
            f"{ROBOT} merge --include-annotations true "
            f"--input '{asserted}' --input '{inferences}' --input '{ontology_path}' "
            f"--output '{merged}'"
        )

        return cmd.replace(DATA_DIR, XCOM_DATADIR)

    # -----------------------------
    # ROBOT verify (SPARQL) + save outputs
    # -----------------------------
    def robotVerifySparqlCmdTemplate() -> str:
        ROBOT = "{{ var.value.robotcmd }}"
        DATA_DIR = "DATA_DIR"
        XCOM_DATADIR = '{{ ti.xcom_pull(task_ids="init_data_dir", key="datadir") }}'

        merged_name = '{{ ti.xcom_pull(task_ids="init_data_dir", key="merged_for_validation_ttl") }}'
        merged_ttl = os.path.join(DATA_DIR, merged_name)
        out_dir = os.path.join(DATA_DIR, "validation", "robot_verify")
        shapes_dir = os.path.join(DATA_DIR, "_shapes")

        cmd = (
            f"mkdir -p '{out_dir}'\n"
            f"SUMMARY='{os.path.join(out_dir, 'summary.txt')}'\n"
            "rm -f \"$SUMMARY\"\n"
            "FAILED=0\n"

            "{% for q in ti.xcom_pull(task_ids='fetch_shapes', key='sparql_files') %}\n"
            f"Q='{{{{ q }}}}'\n"
            f"LOG='{os.path.join(out_dir, '{{ q }}')}.log'\n"
            f"QUERY='{os.path.join(shapes_dir, '{{ q }}')}'\n"

            # Run verify with low verbosity (huge logs were from -vvv)
            f"if {ROBOT} verify --input \"{merged_ttl}\" --queries \"$QUERY\" > \"$LOG\" 2>&1; then\n"
            "  echo \"$Q: PASS\" | tee -a \"$SUMMARY\" >/dev/null\n"
            "else\n"
            "  echo \"$Q: FAIL (see $LOG)\" | tee -a \"$SUMMARY\" >/dev/null\n"
            "  tail -n 120 \"$LOG\" || true\n"
            "  FAILED=1\n"
            "fi\n"
            "{% endfor %}\n"

            "echo \"----\" >> \"$SUMMARY\"\n"
            "if [ \"$FAILED\" -ne 0 ]; then\n"
            "  echo \"SPARQL verify: FAILED\" >> \"$SUMMARY\"\n"
            "  cat \"$SUMMARY\"\n"
            "  exit 1\n"
            "else\n"
            "  echo \"SPARQL verify: OK\" >> \"$SUMMARY\"\n"
            "  cat \"$SUMMARY\"\n"
            "fi\n"
        )

        return cmd.replace(DATA_DIR, XCOM_DATADIR)

    # -----------------------------
    # SHACL validate + save outputs
    # -----------------------------
    @task
    def shacl_validate(ti=None):
        from pyshacl import validate

        data_dir = ti.xcom_pull(task_ids="init_data_dir", key="datadir")
        available = ti.xcom_pull(task_ids="fetch_shapes", key="shape_files")
        artifact = ti.xcom_pull(task_ids="init_data_dir", key="artifact")

        shape_files = shapes_for(artifact, available)
        skipped = [s for s in available if s not in shape_files]
        print(f"SHACL for artifact {artifact!r}: running {len(shape_files)} shape(s)")
        if skipped:
            print("  not applicable to this source, skipped: " + ", ".join(skipped))

        # SHACL checks what the CURATOR ASSERTED, so it runs on the asserted
        # graph, not on asserted+inferences.
        #
        # Reasoning invents focus nodes. In the 2026-10-19 spreadsheets run the
        # data portal shape reported 142 violations of "must be denoted by its
        # name" against a sheet holding 62 data portals, all 62 of which carry
        # the name in dataportal.owl: the extra targets were individuals the
        # reasoner had typed NFDI_0000123 through a property range, never
        # entered as data portals by anyone. The reasoned graph is already
        # covered -- HermiT checks consistency and the verify queries check
        # disjointness -- so validating it again here only manufactures noise.
        merged_name = ti.xcom_pull(task_ids="init_data_dir", key="merged_for_validation_ttl")
        asserted_name = ti.xcom_pull(task_ids="init_data_dir", key="asserted_ttl")
        merged_ttl = os.path.join(data_dir, merged_name)
        if asserted_name and os.path.exists(os.path.join(data_dir, asserted_name)):
            merged_ttl = os.path.join(data_dir, asserted_name)
            print(f"SHACL input: {asserted_name} (asserted only, no inferences)")
        else:
            print(f"SHACL input: {merged_name} (asserted graph not found)")

        # The merged graph carries the ontology, whose own named individuals --
        # mwo:MWO_0001017 "matwerk participant project organization" and
        # MWO_0001018 -- then get validated as if they were harvested data and
        # reported for lacking an institution name. SHACL here is meant to
        # police what WE assert, so the ontology's terms are taken back out.
        ont_path = os.path.join(data_dir, "ontology.owl")

        import rdflib

        def load_graph(path: str) -> "rdflib.Graph":
            """Parse Turtle, falling back to TriG.

            A harvested file can arrive as TriG even when it is named .ttl: the
            Zenodo harvester wraps each deposit's content in a named-graph
            block, which the Turtle parser rejects at the opening brace with
            "expected '.' or '}' or ']' at end of statement". SHACL constrains
            triples rather than quads, so the named graphs are flattened into
            one graph for validation.
            """
            g = rdflib.Graph()
            try:
                g.parse(path, format="turtle")
                return g
            except Exception as exc:                      # noqa: BLE001
                ds = rdflib.Dataset()
                ds.parse(path, format="trig")
                for s, p, o, _ctx in ds.quads((None, None, None, None)):
                    g.add((s, p, o))
                print(f"  {os.path.basename(path)} is not flat Turtle "
                      f"({type(exc).__name__}); parsed as TriG, flattened "
                      f"{len(g)} triples out of its named graphs")
                return g

        data_g = load_graph(merged_ttl)
        before = len(data_g)

        if os.path.exists(ont_path):
            ont_g = rdflib.Graph()
            try:
                ont_g.parse(ont_path)
                for triple in ont_g:
                    data_g.remove(triple)
                print(f"  ontology subtracted for SHACL: {before} -> {len(data_g)} triples")
            except Exception as exc:                      # noqa: BLE001
                print(f"  could not subtract the ontology ({exc}); validating the merge as is")

        # pySHACL below is called with data_graph_format="turtle", so it must be
        # handed flat Turtle whatever the input was. Serialise unconditionally
        # rather than passing the original path through: the original may be
        # TriG, which would fail there exactly as it failed here.
        data_for_shacl = os.path.join(data_dir, "_shacl_data.ttl")
        data_g.serialize(destination=data_for_shacl, format="turtle")

        out_dir = os.path.join(data_dir, "validation", "shacl")
        os.makedirs(out_dir, exist_ok=True)

        any_bad = False
        summary_lines: list[str] = []

        for shp_name in shape_files:
            shp = os.path.join(data_dir, "_shapes", shp_name)
            print("Running SHACL:", shp)

            conforms, _, results_text = validate(
                data_graph=data_for_shacl,
                shacl_graph=shp,
                data_graph_format="turtle",
                shacl_graph_format="turtle",
                advanced=True,
            )

            out_path = os.path.join(out_dir, f"{shp_name}.txt")
            with open(out_path, "w", encoding="utf-8") as f:
                f.write(results_text or "")

            summary_lines.append(f"{shp_name}: {'OK' if conforms else 'FAIL'}  (details: {out_path})")

            if not conforms:
                print(f"---- SHACL report for {shp_name} ----")
                print("\n".join((results_text or "").splitlines()))
                any_bad = True

        summary_path = os.path.join(out_dir, "summary.txt")
        with open(summary_path, "w", encoding="utf-8") as f:
            f.write("\n".join(summary_lines) + "\n")

        print("\n".join(summary_lines))
        print("SHACL summary written to:", summary_path)

        if any_bad:
            raise AirflowFailException("SHACL validation failed (see saved results + logs)")

    @task
    def mark_validated_successful(ti=None):
        data_dir = ti.xcom_pull(task_ids="init_data_dir", key="datadir")
        artifact = ti.xcom_pull(task_ids="init_data_dir", key="artifact")

        if artifact == DEFAULT_ARTIFACT:
            Variable.set(LAST_SUCCESSFUL_VALIDATED_RUN_VARIABLE_NAME, data_dir)
            print(f"Set {LAST_SUCCESSFUL_VALIDATED_RUN_VARIABLE_NAME}={data_dir}")

        Variable.set(f"{LAST_SUCCESSFUL_VALIDATED_RUN_VARIABLE_NAME}__{artifact}", data_dir)
        print(f"Set {LAST_SUCCESSFUL_VALIDATED_RUN_VARIABLE_NAME}__{artifact}={data_dir}")

    def robotHermitExplainValidationCmdTemplate() -> str:
        ROBOT = "{{ var.value.robotcmd }}"
        DATA_DIR = "DATA_DIR"
        XCOM_DATADIR = '{{ ti.xcom_pull(task_ids="init_data_dir", key="datadir") }}'

        merged_name = '{{ ti.xcom_pull(task_ids="init_data_dir", key="merged_for_validation_ttl") }}'
        merged_ttl = os.path.join(DATA_DIR, merged_name)

        explain_md = os.path.join(DATA_DIR, "validation", "hermit_inconsistency.md")
        ru = os.path.join(DATA_DIR, "validation", "hermit_sanitize.ru")
        cmd = (
            f"mkdir -p '{os.path.join(DATA_DIR, 'validation')}'\n"
            # removing owl:topDataProperty rdfs:subPropertyOf owl:topDataProperty
            f"cat > '{ru}' << 'SPARQL'\n"
            "PREFIX owl:  <http://www.w3.org/2002/07/owl#>\n"
            "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n"
            "DELETE WHERE {\n"
            "  owl:topDataProperty rdfs:subPropertyOf owl:topDataProperty .\n"
            "};\n"
            "SPARQL\n"
            f"{ROBOT} query --input '{merged_ttl}' --update '{ru}' --output '{merged_ttl}'\n"
        
            f"{ROBOT} explain --reasoner hermit --input '{merged_ttl}' "
            f"-M inconsistency --explanation '{explain_md}'"
        )
        return cmd.replace(DATA_DIR, XCOM_DATADIR)

    def isvalid(filename: str, ti=None):
        data_dir = ti.xcom_pull(task_ids="init_data_dir", key="datadir")
        path = os.path.join(data_dir, filename)
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            s = f.read()
        if s.strip() != "No explanations found.":
            print(s)
            raise ValueError("Ontology inconsistent or explanation not empty")

    init = init_data_dir()
    pull_asserted_inferences = pull_merge_reason_output()
    shapes = fetch_shapes()

    robot_merge_for_validation = BashOperator(
        task_id="robot_merge_for_validation",
        bash_command=robotMergeForValidationCmdTemplate(),
    )

    robot_hermit_explain = BashOperator(
        task_id="robot_hermit_explain",
        bash_command=robotHermitExplainValidationCmdTemplate(),
    )

    robot_hermit_valid = PythonOperator(
        task_id="robot_hermit_valid",
        python_callable=isvalid,
        op_kwargs={"filename": os.path.join("validation", "hermit_inconsistency.md")},
    )

    robot_verify = BashOperator(
        task_id="robot_verify_sparql",
        bash_command=robotVerifySparqlCmdTemplate(),
    )

    shacl = shacl_validate()
    done = mark_validated_successful()

    init >> [pull_asserted_inferences, shapes]
    pull_asserted_inferences >> robot_merge_for_validation

    robot_merge_for_validation >> robot_hermit_explain >> robot_hermit_valid
    robot_merge_for_validation >> [robot_verify, shacl]
    shapes >> [robot_verify, shacl]

    [robot_verify, shacl, robot_hermit_valid] >> done


validation_checks()
