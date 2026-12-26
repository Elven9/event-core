// Package schema holds the registry test that checks every (event) and
// (job) option in the proto schemas against the rules in the schema plan:
// valid subject templates, valid and unique job kinds, max_attempts at most
// 20, and at most one of the two options per message. It has no non-test
// code.
package schema
