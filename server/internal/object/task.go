package object

type TaskPayload struct {
	Type               string
	CodeFormat         string
	Code               string
	Requirements       []string
	Image              string
	RuntimeQallVersion string
	Dockerfile         string
}
