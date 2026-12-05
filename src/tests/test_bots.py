from src.common.events import BOT_LOGINS, load_bots


def test_bot_list_is_clean():
    assert len(BOT_LOGINS) > 50
    assert all(n == n.lower() and n == n.strip() and " " not in n for n in BOT_LOGINS)
    assert len(set(BOT_LOGINS)) == len(BOT_LOGINS)
    assert "k8s-ci-robot" in BOT_LOGINS and "bors" in BOT_LOGINS


def test_people_with_bot_like_names_are_not_listed():
    for person in ("mrbbot", "gbotrel", "andreubotella"):
        assert person not in BOT_LOGINS


def test_load_bots_skips_comments_and_blanks(tmp_path):
    f = tmp_path / "bots.txt"
    f.write_text("# comment\n\nFoo-Bot\n  bar-robot  \n")
    assert load_bots(f) == ["bar-robot", "foo-bot"]
