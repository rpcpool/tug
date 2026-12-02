package tug.placement

import rego.v1

default decision := {"allow": false, "messages": ["unsupported Tug OPA input version"]}

decision := {"allow": count(messages) == 0, "messages": messages} if {
	input.version == 1
	messages := sort(denials)
}

denials contains message if {
	some group in input.job.groups
	some task in group.tasks
	task.driver == "raw_exec"
	message := sprintf("Task %s uses the prohibited raw_exec driver", [task.name])
}
