const hosts = ["localhost:27017", "localhost:27018", "localhost:27019"];
let config;
try {
  config = rs.conf();
} catch (error) {
  if (error.codeName !== "NotYetInitialized") throw error;
  const members = hosts.map((host, _id) => ({ _id, host }));
  rs.initiate({ _id: "lab4", members });
  config = rs.conf();
}

const configuredHosts = config.members.map(({ host }) => host).sort();
if (config._id !== "lab4" || configuredHosts.join(",") !== hosts.join(",")) {
  throw new Error("Unexpected replica set configuration");
}

const electionDeadline = Date.now() + 60000;
while (Date.now() < electionDeadline) {
  const members = rs.status().members
    .map(({ name, stateStr }) => ({ name, stateStr }));
  const roles = members.map(({ stateStr }) => stateStr).sort().join(",");
  if (roles === "PRIMARY,SECONDARY,SECONDARY") {
    printjson(members);
    quit(0);
  }
  sleep(500);
}
throw new Error("Expected one PRIMARY and two SECONDARY members");
