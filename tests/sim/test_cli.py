import datetime
import os
import subprocess
import sys
import tempfile


def test_cli_runs_and_produces_report():
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        out_path = f.name
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "sim",
                "--data-size",
                "4KB",
                "--n",
                "5",
                "--k-ratio",
                "0.6",
                "--block-size",
                "1KB",
                "--output",
                out_path,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"stderr: {result.stderr}"
        assert os.path.exists(out_path)
        content = open(out_path).read()
        assert "MRT Simulation Report" in content
        assert "Summary" in content
    finally:
        if os.path.exists(out_path):
            os.unlink(out_path)


def test_cli_default_output_filename():
    today = datetime.date.today().isoformat()
    expected_name = f"sim-report-{today}.md"
    if os.path.exists(expected_name):
        os.unlink(expected_name)
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "sim",
                "--data-size",
                "1KB",
                "--n",
                "5",
                "--k-ratio",
                "0.6",
                "--block-size",
                "512",
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"stderr: {result.stderr}"
        assert os.path.exists(expected_name)
    finally:
        if os.path.exists(expected_name):
            os.unlink(expected_name)


def test_cli_network_flags_include_network_section():
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        out_path = f.name
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "sim",
                "--data-size",
                "2KB",
                "--n",
                "5",
                "--k-ratio",
                "0.6",
                "--block-size",
                "256",
                "--network-jitter-ms",
                "5.0",
                "--network-base-latency-ms",
                "1.0",
                "--network-loss",
                "0.0",
                "--network-churn-events",
                "0",
                "--network-retransmit-attempts",
                "2",
                "--network-peer-replacement",
                "--output",
                out_path,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"stderr: {result.stderr}"
        content = open(out_path).read()
        assert "Network Simulation" in content
        assert "Reordered Deliveries" in content
        assert "Retransmits" in content
    finally:
        if os.path.exists(out_path):
            os.unlink(out_path)


def test_cli_network_preset_includes_preset_name():
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        out_path = f.name
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "sim",
                "--data-size",
                "2KB",
                "--n",
                "5",
                "--k-ratio",
                "0.6",
                "--block-size",
                "256",
                "--network-preset",
                "moderate",
                "--output",
                out_path,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"stderr: {result.stderr}"
        content = open(out_path).read()
        assert "Network preset" in content
        assert "moderate" in content
    finally:
        if os.path.exists(out_path):
            os.unlink(out_path)
