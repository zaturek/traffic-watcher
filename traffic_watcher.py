    @workflows.workflow.entrypoint
    async def run(self, input: TrafficInput) -> str:
        summary = await fetch_and_parse_ndw()
        if input.run_label == "debug":
            return json.dumps(summary, ensure_ascii=False)[:3000]
        advice = await judge_traffic(summary, input.run_label)
        result = await push_ntfy(advice)
        return f"{advice}\n[{result}]"


