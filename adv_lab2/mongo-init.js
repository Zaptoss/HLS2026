try {
    rs.status();
} catch (error) {
    if (error.codeName !== 'NotYetInitialized') throw error;
    const result = rs.initiate({_id: 'transfer', members: [{_id: 0, host: 'target-pm:27017'}]});
    if (result.ok !== 1) throw new Error(JSON.stringify(result));
}

for (let attempt = 0; attempt < 60; attempt++) {
    if (db.adminCommand({hello: 1}).isWritablePrimary) quit(0);
    sleep(1000);
}
throw new Error('MongoDB primary did not become ready');
