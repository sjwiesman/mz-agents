"""A workflow engine over the vendored differential dataflow interpreter."""

# engine.pump feeds source changes and worker replies into one dataflow. Read types.ddp for the
# shared vocabulary and engine.PARTS for the files that form the program. A rule can use a fact
# defined in another file. File order is no guarantee of execution order.
#
# To trace a changing answer, follow a driver from inputs through nodes and graph to assignment.
# For an external action, follow its declaration through receipts, providers and dispatch. For a
# permanent decision, start at finals and authority. The bridge publishes the resulting changes back to
# Materialize.
