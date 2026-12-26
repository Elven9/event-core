package bus

// Exported for the external bus_test package, which can't reach
// unexported code but must stay external because it imports testkit,
// and testkit imports bus through topology.
var (
	FillSubject  = fillSubject
	PublishRoute = publish
)
