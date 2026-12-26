# Plans

Each version of the design (`doc/<version>-design.md`) has one plan per component in `doc/plan/<version>/`. A plan is written for whoever implements the component: precise enough to build and test it without guessing.

A plan is the source of truth only until its component is built. After that, the code and its tests are. Plans are not kept in sync with the code; they stay as the record of what was intended for their version. A plan is updated only while its version is in progress; a new version gets a new design and new plans.
