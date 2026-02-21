module.exports = {
    apps: [
        {
            name: "gmx-keeper",
            script: "gmx_keeper.py",
            interpreter: "python3",
            cwd: "/root/GMX_Keeper",
            autorestart: true,
            watch: false,
            env: { PYTHONUNBUFFERED: "1" },
        }
    ]
};
