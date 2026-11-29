import traceback
import json
import time
import re
import datetime
import pytz
import html
import threading

import rating_api
import telegram_api
import helpers
import datastore
import debug


def build_help_text(chat_id, is_private=True):
    register_teams = helpers.get_chat_register_teams(chat_id)
    collect_rosters = helpers.get_chat_collect_rosters(chat_id)

    sections = ["📖 <b>Справка по командам бота</b>"]

    tourn_help = (
        "<b>Поиск турниров:</b>\n"
        "• <code>/tourns &lt;дата/время&gt;</code> — поиск всех доступных турниров\n"
        "• <code>/rtourns &lt;дата/время&gt;</code> — поиск только рейтингуемых турниров\n"
        "  <i>Формат даты:</i> текстом (<code>сегодня</code>, <code>завтра</code>, <code>в субботу</code>, <code>в пятницу 19:00</code>) или датой (<code>15.08</code>, <code>2026-08-15</code>).\n"
        "  <i>Примеры:</i> <code>/tourns сегодня</code>, <code>/tourns завтра в 18:00</code>, <code>/rtourns 15.08</code>\n\n"
        "<b>Создание опросов:</b>\n"
        "• <code>/poll &lt;номера&gt; [название] [до дата/время]</code> — опрос по выбранным турнирам\n"
        "  <i>Параметры:</i>\n"
        "  - <code>номера</code>: через запятую (напр. <code>1,3,5</code>) из списка /tourns или /rtourns\n"
        "  - <code>[название]</code>: тема опроса (по умолчанию \"Выбираем\")\n"
        "  - <code>[до дата/время]</code>: время автозавершения после слова <b>до</b> (напр. <code>до пятницы 20:00</code>)\n"
        "  <i>Пример:</i> <code>/poll 1,3,5 Играем в эти выходные до пятницы 20:00</code>\n\n"
        "<b>Управление опросами:</b>\n"
        "• <code>/stop</code> (reply на опрос) — подвести итоги и завершить опрос\n"
        "• <code>/cancel</code> (reply на опрос) — отменить опрос без итогов\n"
        "• <code>/feedback</code> — опрос впечатлений о сыгранном пакете"
    )

    if is_private:
        sections.append(tourn_help)
        roster_help_lines = []
        if collect_rosters:
            roster_help_lines.append("• Кнопка <b>«📋 Составы»</b> внизу экрана (или <code>/roster</code>, <code>/myteams</code>) — форма для сдачи и управления составами")
        roster_help_lines.append("• <code>/rosters</code> (или <code>/exportroster</code>, <code>/csv</code>) — статус сбора составов и скачивание CSV для сайта рейтинга")
        if collect_rosters:
            roster_help_lines.append("• <code>/setmyid &lt;ID_или_ФИО&gt;</code> (или <code>/myid</code>) — привязка профиля на сайте рейтинга (также доступна в разделе «📋 Составы»)")
        sections.append("<b>Управление составами команд:</b>\n" + "\n".join(roster_help_lines))
        sections.append(
            "<b>Настройки:</b>\n"
            "• <code>/setregisterteams &lt;on|off&gt;</code> — включение/выключение регистрации команд на турнир\n"
            "• <code>/setcollectrosters &lt;on|off&gt;</code> — включение/выключение сбора и ввода составов\n"
            "• <code>/setvenues &lt;id1,id2...&gt;</code> — настройка мониторинга площадок\n"
            "• <code>/settimezone &lt;tz&gt;</code> — часовой пояс чата (напр. Europe/Moscow)\n"
            "• <code>/setmindifficulty &lt;N&gt;</code> — мин. сложность турниров\n"
            "• <code>/setmaxdifficulty &lt;N&gt;</code> — макс. сложность турниров"
        )
        sections.append(
            "<b>Системные:</b>\n"
            "• <code>/help</code> — эта справка"
        )
    else:
        if register_teams:
            sections.append(
                "<b>Регистрация команд:</b>\n"
                "• <b>Reply с названием команды</b> на анонс турнира — зарегистрировать команду\n"
                "• <code>/unregister</code> (как reply) — отменить регистрацию команды\n"
                "• <code>/rosters</code> (или <code>/exportroster</code>, <code>/csv</code>) — статус сбора составов и скачивание CSV для сайта рейтинга"
            )
        else:
            sections.append(
                "<b>Составы команд:</b>\n"
                "• <code>/rosters</code> (или <code>/exportroster</code>, <code>/csv</code>) — статус сбора составов и скачивание CSV для сайта рейтинга"
            )
        sections.append(tourn_help)
        sections.append(
            "<b>Настройки чата:</b>\n"
            "• <code>/setregisterteams &lt;on|off&gt;</code> — включение/выключение регистрации команд на турнир\n"
            "• <code>/setcollectrosters &lt;on|off&gt;</code> — включение/выключение сбора и ввода составов\n"
            "• <code>/setvenues &lt;id1,id2...&gt;</code> — настройка мониторинга площадок\n"
            "• <code>/settimezone &lt;tz&gt;</code> — часовой пояс чата\n"
            "• <code>/setmindifficulty &lt;N&gt;</code> / <code>/setmaxdifficulty &lt;N&gt;</code> — фильтр сложности"
        )
        if helpers.is_admin_user(chat_id):
            sections.append(
                "<b>Администрирование (только для админа):</b>\n"
                "• <code>/del</code> (reply) — удалить сообщение\n"
                "• <code>/react</code> (reply) — поставить реакцию ❤️"
            )

    return "\n\n".join(sections)



def check_and_update_active_sync_requests(monitored_venues):
    if not monitored_venues:
        return

    for venue_id, chat_ids in monitored_venues.items():
        if not str(venue_id).strip().isdigit():
            continue
        try:
            upcoming_reqs = rating_api.get_upcoming_sync_requests(venue_id)
        except Exception as e:
            print(f"Error fetching upcoming sync requests for venue {venue_id}: {e}")
            continue

        if not upcoming_reqs:
            continue

        remote_by_id = {str(r["id"]): r for r in upcoming_reqs}

        for chat_id in chat_ids:
            try:
                active_regs = datastore.get_all_active_registrations(chat_id=chat_id)
            except Exception as e:
                print(f"Error fetching active registrations for chat {chat_id}: {e}")
                continue

            if not active_regs:
                continue

            chat_config = datastore.get_chat_config(chat_id) or {}
            tz_name = helpers.resolve_timezone(chat_config.get("timezone"))

            for reg in active_regs:
                s_id = str(reg.get("sync_req_id"))
                if s_id not in remote_by_id:
                    continue

                # Backfill venue_id if not present
                if not reg.get("venue_id") and venue_id:
                    try:
                        v_val = int(venue_id) if str(venue_id).isdigit() else venue_id
                        reg["venue_id"] = v_val
                        datastore.get_datastore_client().put(reg)
                    except Exception as e:
                        print(f"Error backfilling venue_id for reg {s_id}: {e}")

                remote_req = remote_by_id[s_id]
                remote_dt = remote_req.get("dateStart")
                if not remote_dt:
                    continue

                remote_ts = int(remote_dt.timestamp())
                remote_start_time_str = (
                    remote_dt.astimezone(pytz.timezone(tz_name)).strftime("%d.%m %H:%M")
                )

                old_ts = helpers.get_registration_start_ts(reg)
                old_start_str = reg.get("start_time", "")
                time_changed = (
                    (old_ts is not None and old_ts != remote_ts)
                    or (old_start_str and old_start_str != remote_start_time_str)
                )

                rep_form, rep_is_fem = helpers.get_person_form(remote_req.get("representative"))
                new_rep_text = ("Представительница: " if rep_is_fem else "Представитель: ") + rep_form
                rep_changed = new_rep_text != reg.get("representative_text", "")

                narr_form, narr_is_fem = helpers.get_person_form(remote_req.get("narrator"))
                new_narr_text = ("Ведущая: " if narr_is_fem else "Ведущий: ") + narr_form
                narr_changed = new_narr_text != reg.get("narrator_text", "")

                remote_status = remote_req.get("status")
                is_canceled = remote_status in ("C", "D")
                status_changed = is_canceled and reg.get("status") == "active"

                if not (time_changed or rep_changed or narr_changed or status_changed):
                    continue

                tourn_id = reg.get("tourn_id") or remote_req.get("tourn_id") or s_id
                url = f'https://rating.chgk.info/tournament/{tourn_id}'
                tourn_name = reg.get("tourn_name", "")
                msg_id = reg.get("message_id")
                is_reg_teams = reg.get("register_teams", True)

                if is_reg_teams:
                    collect_rosters = helpers.get_chat_collect_rosters(chat_id)
                    new_text = helpers.format_team_registration_text(
                        tourn_name,
                        url,
                        new_rep_text,
                        new_narr_text,
                        remote_start_time_str,
                        reg.get("teams", []),
                        include_roster_prompt=collect_rosters,
                        sync_req_id=s_id,
                        chat_id=chat_id,
                        is_canceled=is_canceled,
                    )
                else:
                    new_text = f'Подана заявка на <a href="{url}">"{tourn_name}"</a>. {new_rep_text}. {new_narr_text}. Начало: {remote_start_time_str}'
                    if is_canceled:
                        new_text += "\n\n❌ <b>Заявка отменена на сайте рейтинга.</b>"

                reg["start_time"] = remote_start_time_str
                reg["start_time_ts"] = remote_ts
                reg["representative_text"] = new_rep_text
                reg["narrator_text"] = new_narr_text
                if remote_req.get("tourn_id"):
                    reg["tourn_id"] = remote_req.get("tourn_id")
                if is_canceled:
                    reg["status"] = "canceled"

                try:
                    datastore.update_team_registration(reg)
                except Exception as e:
                    print(f"Error updating registration entity {chat_id}_{s_id}: {e}")

                if msg_id:
                    try:
                        edit_resp = telegram_api.edit_message_text(int(chat_id), msg_id, new_text)
                        if status_changed and is_canceled:
                            thread_id = reg.get("thread_id") or chat_config.get("thread_id")
                            reply_to_id = msg_id if (edit_resp and edit_resp.ok) else None
                            telegram_api.send_message(
                                int(chat_id),
                                thread_id,
                                f'❌ <b>Заявка на турнир «{tourn_name}» отменена на сайте рейтинга.</b>',
                                formatted=True,
                                reply_to_message_id=reply_to_id,
                            )
                    except Exception as e:
                        print(f"Error editing message {msg_id} in chat {chat_id}: {e}")


def system_tic_handler():
    t0 = time.perf_counter()
    # telegram_api.set_webhook()
    
    for task, multiple_candidates in datastore.traverse_finished_tasks():
        thread_id = None
        chat_config = datastore.get_chat_config(task["chat_id"])
        if chat_config:
            thread_id = chat_config.get("thread_id", None)
            
        telegram_api.finalize_poll(
            task["chat_id"],
            thread_id,
            task["message_id"],
            task.get("tourn_ids", []),
            with_results=task.get("with_results", False),
            multiple_candidates=multiple_candidates,
        )
        
    monitored_venues = datastore.get_monitored_venues()
    for venue_id, chat_ids in monitored_venues.items():
        if not str(venue_id).strip().isdigit():
            continue
        sync_reqs = rating_api.get_new_sync_requests(venue_id)
        if not sync_reqs:
            continue
            
        for sync_req in sync_reqs:
            if datastore.is_known_sync_request(sync_req["id"]):
                continue

            tourn = rating_api.get_tourn_by_id(sync_req["tourn_id"])
            if not tourn or not tourn.get("name"):
                continue
            
            datastore.add_known_sync_request(sync_req["id"])
            tourn_name = tourn["name"]
            
            representative_form, representative_is_feminine = (
                helpers.get_person_form(sync_req["representative"])
            )
            if representative_is_feminine:
                representative_text = "Представительница: " + representative_form
            else:
                representative_text = "Представитель: " + representative_form

            narrator_form, narrator_is_feminine = helpers.get_person_form(
                sync_req["narrator"]
            )
            if narrator_is_feminine:
                narrator_text = "Ведущая: " + narrator_form
            else:
                narrator_text = "Ведущий: " + narrator_form

            url = f'https://rating.chgk.info/tournament/{sync_req["tourn_id"]}'
            
            for chat_id in chat_ids:
                chat_config = datastore.get_chat_config(chat_id) or {}
                start_time = (
                    sync_req["dateStart"]
                    .astimezone(
                        pytz.timezone(
                            helpers.resolve_timezone(chat_config.get("timezone"))
                        )
                    )
                    .strftime("%d.%m %H:%M")
                )
                
                start_time_ts = int(sync_req["dateStart"].timestamp())
                
                thread_id = chat_config.get("thread_id", None)
                register_teams = helpers.get_chat_register_teams(chat_id)
                collect_rosters = helpers.get_chat_collect_rosters(chat_id)

                if register_teams:
                    msg_text = helpers.format_team_registration_text(
                        tourn_name, url, representative_text, narrator_text, start_time, [], include_roster_prompt=collect_rosters
                    )
                    resp = telegram_api.send_message(
                        int(chat_id),
                        thread_id,
                        msg_text,
                        formatted=True,
                    )
                    if resp and resp.ok:
                        res_data = resp.json().get("result", {})
                        message_id = res_data.get("message_id")
                        if message_id:
                            rep_user_id = None
                            if representative_text:
                                rep_id_match = re.search(r'\b(\d{4,7})\b', representative_text)
                                if rep_id_match:
                                    rep_mapping = datastore.find_user_by_rating_id(int(rep_id_match.group(1)))
                                    if rep_mapping:
                                        rep_user_id = rep_mapping.get("telegram_user_id")

                            datastore.add_team_registration(
                                int(chat_id),
                                thread_id,
                                sync_req["id"],
                                message_id,
                                tourn_name,
                                representative_text,
                                narrator_text,
                                start_time,
                                start_time_ts=start_time_ts,
                                created_by_user_id=rep_user_id,
                                tourn_id=sync_req["tourn_id"],
                                register_teams=True,
                                venue_id=int(venue_id) if str(venue_id).isdigit() else venue_id,
                            )
                else:
                    msg_text = f'Подана заявка на <a href="{url}">"{tourn_name}"</a>. {representative_text}. {narrator_text}. Начало: {start_time}'
                    resp = telegram_api.send_message(
                        int(chat_id),
                        thread_id,
                        msg_text,
                        formatted=True,
                    )
                    if resp and resp.ok:
                        res_data = resp.json().get("result", {})
                        message_id = res_data.get("message_id")
                        if message_id:
                            rep_user_id = None
                            if representative_text:
                                rep_id_match = re.search(r'\b(\d{4,7})\b', representative_text)
                                if rep_id_match:
                                    rep_mapping = datastore.find_user_by_rating_id(int(rep_id_match.group(1)))
                                    if rep_mapping:
                                        rep_user_id = rep_mapping.get("telegram_user_id")

                            datastore.add_team_registration(
                                int(chat_id),
                                thread_id,
                                sync_req["id"],
                                message_id,
                                tourn_name,
                                representative_text,
                                narrator_text,
                                start_time,
                                start_time_ts=start_time_ts,
                                created_by_user_id=rep_user_id,
                                tourn_id=sync_req["tourn_id"],
                                register_teams=False,
                                venue_id=int(venue_id) if str(venue_id).isdigit() else venue_id,
                            )

    # Check for updates in existing active sync requests (e.g. edited start time, narrator, cancellation)
    check_and_update_active_sync_requests(monitored_venues)

    # Clean up and delete old registrations past their deadline (older than 14 days)
    datastore.cleanup_old_registrations(days=14)

    # Check automated roster reminders
    now_ts = int(time.time())
    active_regs = datastore.get_all_active_registrations()
    for reg in active_regs:
        reg_chat_id = reg.get("chat_id")
        if not helpers.get_chat_collect_rosters(reg_chat_id):
            continue
        start_ts = helpers.get_registration_start_ts(reg)
        if start_ts:
            if now_ts < start_ts:
                # Tournament has not started yet! Do not send any reminders before start_ts.
                continue
            if now_ts - start_ts > 86400:
                # Tournament already passed (started more than 24 hours ago). Do not send automated reminders.
                continue
        else:
            created_at = reg.get("created_at")
            created_ts = int(created_at.timestamp()) if (created_at and hasattr(created_at, "timestamp")) else 0
            if created_ts and (now_ts - created_ts > 86400):
                # Registration is older than 24 hours. Do not send automated reminders.
                continue

        teams = reg.get("teams", [])
        updated_teams = False
        for t in teams:
            if not t.get("roster_submitted") and not t.get("roster"):
                rem_count = t.get("reminders_count", 0)
                if rem_count >= 10:
                    # Maximum 10 automated reminders reached; representative can send manual reminders if needed.
                    continue
                last_rem = t.get("last_reminder_ts", 0)

                should_remind = False
                if rem_count == 0:
                    should_remind = True
                else:
                    # Subsequent reminders follow intervals after 1st reminder
                    interval_map = {1: 3000, 2: 3000, 3: 3000, 4: 1800, 5: 900}
                    req_interval = interval_map.get(rem_count, 900)
                    if now_ts - last_rem >= req_interval:
                        should_remind = True

                if should_remind:
                    user_id = t.get("user_id")
                    team_name = t.get("display_name") or t.get("team_name")
                    tourn_name = reg.get("tourn_name")
                    msg_text = (
                        f"⏰ <b>Напоминание о сдаче состава!</b>\n\n"
                        f"Наступило время турнира <b>\"{tourn_name}\"</b>.\n"
                        f"Пожалуйста, сдайте состав вашей команды <b>\"{team_name}\"</b>."
                    )
                    markup = helpers.get_roster_inline_markup(
                        webapp_url=helpers.get_webapp_url(start_param=f"roster_{reg.get('sync_req_id')}_{reg_chat_id}"),
                        text="📋 Сдать состав"
                    )
                    pm_res = telegram_api.send_message(user_id, None, msg_text, formatted=True, reply_markup=markup)
                    if pm_res and pm_res.ok:
                        datastore.mark_user_bot_started(user_id)
                    elif pm_res and pm_res.status_code == 403:
                        datastore.mark_user_bot_blocked(user_id)
                        rep_uid = reg.get("created_by_user_id")
                        if rep_uid and rep_uid != user_id and rem_count == 0:
                            username = t.get("username", "")
                            user_contact = f"@{username}" if username else f"ID {user_id}"
                            rep_warn = (
                                f"⚠️ <b>Напоминание о сдаче состава не доставлено</b>\n\n"
                                f"Знаток команды <b>«{team_name}»</b> ({user_contact}) на турнир <b>«{tourn_name}»</b> "
                                f"еще не запускал бота, поэтому бот не может отправить ему личное сообщение.\n\n"
                                f"Пожалуйста, отправьте ему напоминание в ЛС от своего имени."
                            )
                            telegram_api.send_message(rep_uid, None, rep_warn, formatted=True)
                    t["reminders_count"] = rem_count + 1
                    t["last_reminder_ts"] = now_ts
                    updated_teams = True
        if updated_teams:
            datastore.update_team_registration(reg)

    # Pre-warm MiniApp caches (venues, titles, backfills, suggestions)
    prewarm_miniapp_caches(monitored_venues, active_regs)

    datastore.cleanup_old_cached_tournaments()
    datastore.cleanup_old_cached_team_base(days=14)
    datastore.cleanup_old_cached_team_players(days=14)
    datastore.cleanup_old_chat_commands()
    debug.log("system_tic_handler", t0)


def prewarm_miniapp_caches(monitored_venues, active_regs):
    """
    Background cron pre-warming for MiniApp:
    1. Pre-warms CachedVenue for all monitored venues and active tournaments.
    2. Backfills any missing venue_id in active registrations to Datastore.
    3. Pre-warms chat_title in ChatConfig for all active tournament chats.
    4. Triggers background sync for venues with roster/registration enabled that lack VenueData
       and haven't been synced recently.
    """
    try:
        candidate_venue_ids = set()
        sync_venue_ids = set()
        chat_sync_enabled_cache = {}

        def _is_chat_sync_enabled(cid):
            if cid not in chat_sync_enabled_cache:
                chat_sync_enabled_cache[cid] = (
                    helpers.get_chat_collect_rosters(cid)
                    or helpers.get_chat_register_teams(cid)
                )
            return chat_sync_enabled_cache[cid]

        for v, c_ids in (monitored_venues or {}).items():
            if str(v).strip().isdigit():
                vid_int = int(v)
                candidate_venue_ids.add(vid_int)
                if any(_is_chat_sync_enabled(c_id) for c_id in (c_ids or [])):
                    sync_venue_ids.add(vid_int)

        for reg in (active_regs or []):
            v_id = reg.get("venue_id")
            if v_id and not str(v_id).strip().isdigit():
                v_id = None
            c_id = reg.get("chat_id")
            s_id = reg.get("sync_req_id")

            # Resolve venue_id if missing
            if not v_id and c_id:
                for mv_id, c_ids in (monitored_venues or {}).items():
                    if str(mv_id).strip().isdigit() and str(c_id) in [str(c) for c in c_ids]:
                        v_id = int(mv_id)
                        break
                if not v_id:
                    cfg = datastore.get_chat_config(c_id)
                    if cfg and cfg.get("venues"):
                        for cand in cfg["venues"]:
                            if str(cand).strip().isdigit():
                                v_id = int(cand)
                                break

                if not v_id and s_id and str(s_id).isdigit():
                    try:
                        sr = rating_api.get_sync_request_details(s_id)
                        if sr and sr.get("venue_id") and str(sr["venue_id"]).strip().isdigit():
                            v_id = int(sr["venue_id"])
                    except Exception:
                        pass

                if v_id and str(v_id).strip().isdigit():
                    v_val = int(v_id)
                    reg["venue_id"] = v_val
                    try:
                        ds_client = datastore.get_datastore_client()
                        ds_key = ds_client.key("TeamRegistration", f"{c_id}_{s_id}")
                        reg_entity = ds_client.get(ds_key)
                        if reg_entity and not reg_entity.get("venue_id"):
                            reg_entity["venue_id"] = v_val
                            ds_client.put(reg_entity)
                    except Exception as e:
                        print(f"Error persisting prewarmed venue_id for {s_id}: {e}")

            if v_id:
                v_int = int(v_id)
                candidate_venue_ids.add(v_int)
                sync_venue_ids.add(v_int)

            # Pre-warm chat_title if missing in ChatConfig
            if c_id:
                try:
                    c_cfg = datastore.get_chat_config(c_id)
                    if not (c_cfg and (c_cfg.get("chat_title") or c_cfg.get("title"))):
                        datastore.get_chat_title(c_id)
                except Exception:
                    pass

        now_utc = datetime.datetime.now(pytz.utc)

        # Pre-warm CachedVenue for all candidate venues (if missing or older than 7 days)
        for vid in candidate_venue_ids:
            try:
                cv = datastore.get_cached_venue(vid, max_age_days=7)
                if not cv:
                    rating_api.get_venue_by_id(vid)
            except Exception as e:
                print(f"Error prewarming venue {vid}: {e}")

            if vid not in sync_venue_ids:
                continue

            # Check if VenueData exists for this venue; if not, trigger sync unless recently synced
            try:
                v_data = datastore.get_venue_data(vid)
                if not v_data or not v_data.get("teams"):
                    sync_state = datastore.get_venue_sync_state(vid)
                    last_synced_at = sync_state.get("last_synced_at") if sync_state else None
                    recently_synced = False
                    if isinstance(last_synced_at, datetime.datetime):
                        if last_synced_at.tzinfo is None:
                            last_synced_at = pytz.utc.localize(last_synced_at)
                        recently_synced = (now_utc - last_synced_at) < datetime.timedelta(hours=24)
                    if not recently_synced:
                        helpers.trigger_venue_sync(vid)
            except Exception as e:
                print(f"Error checking VenueData for {vid}: {e}")

    except Exception as exc:
        print(f"Error in prewarm_miniapp_caches: {exc}")


def handle_callback_query(cq):
    cq_id = cq.get("id")
    user_id = cq.get("from", {}).get("id")
    username = cq.get("from", {}).get("username", "")
    if user_id:
        datastore.mark_user_bot_started(user_id, username=username)

    if cq_id:
        telegram_api.answer_callback_query(
            cq_id,
            text="Сдача и управление составами команд выполняются по кнопке «📋 Составы» внизу экрана.",
            show_alert=True
        )


def handle_export_roster(chat_id, thread_id=None):
    now_ts = int(time.time())
    if chat_id > 0:
        if helpers.is_debug_allowed(user_id=chat_id, chat_id=chat_id):
            raw_regs = datastore.get_all_active_registrations()
        else:
            raw_regs = datastore.get_user_representative_registrations(chat_id)
    else:
        raw_regs = datastore.get_all_active_registrations(chat_id)

    valid_regs = []
    seen_keys = set()
    for reg in raw_regs:
        sync_req_id = reg.get("sync_req_id")
        reg_chat_id = reg.get("chat_id")
        key = (sync_req_id, reg_chat_id)
        if key in seen_keys:
            continue
        seen_keys.add(key)

        start_ts = helpers.get_registration_start_ts(reg)
        if start_ts and (now_ts - start_ts > 172800):
            reg["status"] = "archived"
            datastore.update_team_registration(reg)
            continue

        valid_regs.append(reg)

    if not valid_regs:
        if chat_id > 0:
            telegram_api.send_message(chat_id, thread_id, "Вам пока не доступны активные заявки команд на ближайшие турниры.\n\nИспользуйте <code>/setmyid &lt;ваш ID на сайте рейтинга&gt;</code> для привязки вашего аккаунта представителя.", formatted=True)
        else:
            telegram_api.send_message(chat_id, thread_id, "В данном чате пока нет активных открытых заявок на ближайшие турниры.", formatted=True)
        return

    for reg in valid_regs:
        sync_req_id = reg.get("sync_req_id")
        reg_chat_id = reg.get("chat_id")
        collect_rosters = helpers.get_chat_collect_rosters(reg_chat_id)
        tourn_name = reg.get("tourn_name", "Турнир")
        teams = reg.get("teams", [])
        
        submitted_count = sum(1 for t in teams if t.get("roster_submitted") or t.get("roster"))
        lines = [
            f"📊 <b>Статус сбора составов: \"{tourn_name}\"</b>",
            f"Всего зарегистрированных команд: <b>{len(teams)}</b> | Сдано составов: <b>{submitted_count}</b>",
            ""
        ]
        
        if not teams:
            lines.append("<i>(команды пока не зарегистрированы)</i>")
        else:
            for idx, t in enumerate(teams, 1):
                t_disp = t.get("display_name") or t.get("team_name", "Команда")
                u_disp = f"@{t['username']}" if t.get("username") else f"ID {t.get('user_id')}"
                r_list = t.get("roster", [])
                p_count = len(r_list)
                uid = t.get("user_id")
                
                if t.get("roster_submitted") or p_count > 0:
                    st_icon = "🟢"
                    st_text = f"состав сдан ({p_count} чел.)"
                elif uid and not datastore.has_user_started_bot(uid):
                    st_icon = "⚠️"
                    st_text = "бот не запущен в ЛС (состав не сдан)"
                else:
                    st_icon = "🔴"
                    st_text = "состав НЕ сдан (0 чел.)"
                
                lines.append(f"{idx}. {st_icon} <b>{t_disp}</b> — {st_text}")
                lines.append(f"   Ответственный: {u_disp}")

        lines.append("")
        lines.append("<i>Управление составами, напоминания и возврат на доработку доступны в разделе «Составы».</i>")
        telegram_api.send_message(chat_id, thread_id, "\n".join(lines), formatted=True)

        if teams and any(t.get("roster") or t.get("roster_submitted") for t in teams):
            csv_content = helpers.generate_roster_csv(teams)
            tourn_name_safe = "".join(c for c in tourn_name if c.isalnum() or c in (" ", "_", "-")).strip().replace(" ", "_")
            filename = f"roster_{sync_req_id}_{tourn_name_safe}.csv"
            caption = f"📊 CSV со сданными составами турнира «{tourn_name}»"
            telegram_api.send_document(chat_id, csv_content, filename, caption=caption, message_thread_id=thread_id)


def handle_private_message(body):
    msg = body["message"]
    chat_id = msg["chat"]["id"]
    user_id = msg["from"]["id"]
    text = msg.get("text", "").strip()
    datastore.mark_user_bot_started(user_id, username=msg["from"].get("username", ""))

    state_name, context_data = datastore.get_user_state(user_id)

    if helpers.is_debug_allowed(user_id=user_id, chat_id=chat_id) and text.startswith("/testreg"):
        tourn_name = "Тестовый кубок сообщества"
        url = "https://rating.chgk.info/tournament/5000"
        representative_text = "Представитель: Тест Тестов"
        narrator_text = "Ведущий: Тест Ведущий"
        start_time = "сегодня в 19:00"
        sync_req_id = f"test_{int(time.time())}"

        msg_text = helpers.format_team_registration_text(
            tourn_name, url, representative_text, narrator_text, start_time, []
        )
        resp = telegram_api.send_message(chat_id, None, msg_text, formatted=True)
        if resp and resp.ok:
            res_data = resp.json().get("result", {})
            message_id = res_data.get("message_id")
            if message_id:
                datastore.add_team_registration(
                    chat_id,
                    None,
                    sync_req_id,
                    message_id,
                    tourn_name,
                    representative_text,
                    narrator_text,
                    start_time,
                    created_by_user_id=user_id,
                )
        return True

    if "reply_to_message" in msg:
        reply_msg_id = msg["reply_to_message"]["message_id"]
        reg = datastore.get_team_registration_by_msg(chat_id, reply_msg_id)
        if reg:
            username = msg["from"].get("username", "")
            first_name = msg["from"].get("first_name", "")
            last_name = msg["from"].get("last_name", "")
            user_disp = username or f"{first_name} {last_name}".strip()
            raw_text = text.strip()

            if raw_text.lower() in ("/unregister", "отмена") or raw_text.lower().startswith("/unregister") or raw_text.lower().startswith("отмена"):
                user_team = None
                for t in reg.get("teams", []):
                    if t.get("user_id") == user_id:
                        user_team = t
                        break
                if not helpers.can_unregister_team(reg, user_team):
                    return True
                updated_entity = datastore.unregister_team_in_ds(chat_id, reg["sync_req_id"], user_id)
                if updated_entity:
                    teams = updated_entity.get("teams", [])
                    url = f'https://rating.chgk.info/tournament/{reg.get("tourn_id") or reg.get("sync_req_id")}'
                    collect_rosters = helpers.get_chat_collect_rosters(chat_id)
                    new_text = helpers.format_team_registration_text(
                        reg.get("tourn_name", ""),
                        url,
                        reg.get("representative_text", ""),
                        reg.get("narrator_text", ""),
                        reg.get("start_time", ""),
                        teams,
                        include_roster_prompt=collect_rosters,
                    )
                    telegram_api.edit_message_text(chat_id, reg["message_id"], new_text)
            elif not raw_text.startswith("/"):
                if not helpers.is_registration_open(reg) or not helpers.is_valid_team_name(raw_text):
                    return True
                team_name = raw_text.strip()
                updated_entity = datastore.register_team_in_ds(chat_id, reg["sync_req_id"], team_name, user_id, user_disp)
                if updated_entity:
                    teams = updated_entity.get("teams", [])
                    url = f'https://rating.chgk.info/tournament/{reg.get("tourn_id") or reg.get("sync_req_id")}'
                    collect_rosters = helpers.get_chat_collect_rosters(chat_id)
                    new_text = helpers.format_team_registration_text(
                        reg.get("tourn_name", ""),
                        url,
                        reg.get("representative_text", ""),
                        reg.get("narrator_text", ""),
                        reg.get("start_time", ""),
                        teams,
                        include_roster_prompt=collect_rosters,
                    )
                    telegram_api.edit_message_text(chat_id, reg["message_id"], new_text)
                    telegram_api.set_message_reaction(chat_id, msg["message_id"], "❤️")


            return True

    if helpers.is_debug_allowed(user_id=user_id, chat_id=chat_id) and text.startswith("/testroster"):

        sync_req_id = f"test_{int(time.time())}"
        group_chat_id = chat_id
        datastore.add_team_registration(group_chat_id, None, sync_req_id, 999999, "Тестовый кубок сообщества", "Представитель: Тест", "Ведущий: Тест", "19:00")
        datastore.register_team_in_ds(group_chat_id, sync_req_id, "Тестовые знатоки", user_id, "user")
        markup = helpers.get_roster_inline_markup(
            webapp_url=helpers.get_webapp_url(start_param=f"roster_{sync_req_id}_{group_chat_id}"),
            text="📋 Открыть тестовый состав"
        )
        telegram_api.send_message(
            chat_id,
            None,
            "Тестовый турнир создан. Нажмите кнопку ниже для ввода состава:",
            reply_markup=markup,
        )
        return True

    if text.startswith("/start"):
        telegram_api.set_chat_menu_button(chat_id=chat_id, text="📋 Составы")
        parts = text.split()
        if len(parts) > 1:
            raw_param = parts[1].replace("startapp=", "").strip()
            if raw_param.startswith("roster_"):
                params = raw_param.split("_")
                sync_req_id = params[1] if len(params) >= 2 else None
                group_chat_id = int(params[2]) if len(params) >= 3 and params[2].lstrip("-").isdigit() else None
                reg = datastore.get_team_registration(group_chat_id, sync_req_id) if group_chat_id and sync_req_id else None
                tourn_name = reg.get("tourn_name", "") if reg else ""
                tourn_str = f" на турнир <b>«{tourn_name}»</b>" if tourn_name else ""
                webapp_url = helpers.get_webapp_url(start_param=raw_param)
                markup = helpers.get_roster_inline_markup(webapp_url=webapp_url, text="📋 Открыть состав команды")
                telegram_api.send_message(
                    chat_id,
                    None,
                    f"Для ввода и редактирования состава команды{tourn_str} нажмите кнопку ниже:",
                    formatted=True,
                    reply_markup=markup,
                )
                return True

        markup = helpers.get_roster_inline_markup(text="📋 Открыть составы")
        telegram_api.send_message(
            chat_id,
            None,
            "Привет! Для ввода и управления составами ваших команд нажмите кнопку ниже:",
            formatted=True,
            reply_markup=markup,
        )
        return True

    state_name, context_data = datastore.get_user_state(user_id)

    # Check command escape when user is in input mode
    if text.startswith("/") or text.lower() in ("отмена", "cancel", "stop", "назад"):
        if text in ("/cancel", "/stop") or text.lower() in ("отмена", "cancel", "stop", "назад"):
            datastore.clear_user_state(user_id)
            markup = helpers.get_roster_inline_markup(text="📋 Открыть составы")
            telegram_api.send_message(
                chat_id,
                None,
                "❌ <b>Действие отменено.</b>\n<i>Для сдачи составов нажмите кнопку ниже:</i>",
                formatted=True,
                reply_markup=markup,
            )
            return True
        elif text.startswith("/"):
            datastore.clear_user_state(user_id)

    if text.startswith("/setmyid") or text.startswith("/myid"):
        parts = text.split(None, 1)
        if len(parts) > 1 and parts[1].strip():
            arg = parts[1].strip()
            if arg.isdigit():
                pid = int(arg)
                pdata = rating_api.get_player_by_id(pid)
                if pdata:
                    datastore.set_user_mapping(
                        user_id,
                        pid,
                        pdata.get("name", ""),
                        pdata.get("surname", ""),
                        pdata.get("patronymic", ""),
                        pdata.get("town", ""),
                        msg["from"].get("username", "")
                    )
                    fio = f"{pdata.get('surname')} {pdata.get('name')} {pdata.get('patronymic', '')}".strip()
                    town_str = f" ({pdata['town']})" if pdata.get("town") else ""
                    telegram_api.send_message(chat_id, None, f"✅ <b>Успешно привязан профиль сайта рейтинга!</b>\n\n👤 [ID {pid}] <b>{fio}</b>{town_str}", formatted=True)
                    return True
                else:
                    telegram_api.send_message(chat_id, None, f"❌ Игрок с ID {pid} не найден в базе сайта рейтинга.", formatted=True)
                    return True
            else:
                telegram_api.send_chat_action(chat_id, "typing")
                found = rating_api.search_players(arg)
                if not found:
                    telegram_api.send_message(chat_id, None, f"❌ Игроки по запросу \"{arg}\" не найдены.", formatted=True)
                    return True
                lines = [f"Результаты поиска игроков по запросу «{arg}»:"]
                for idx, p in enumerate(found[:8], 1):
                    p_name = f"{p.get('name', '')} {p.get('surname', '')}".strip()
                    t_str = f" ({p['town']})" if p.get("town") else ""
                    lines.append(f"{idx}. [ID <code>{p['id']}</code>] <b>{p_name}</b>{t_str}")
                lines.append("")
                lines.append("Для привязки отправьте команду:\n<code>/setmyid <ID></code>")
                telegram_api.send_message(chat_id, None, "\n".join(lines), formatted=True)
                return True

        mapping = datastore.get_user_mapping(user_id)
        if mapping and mapping.get("rating_player_id"):
            fio = f"{mapping.get('surname')} {mapping.get('name')} {mapping.get('patronymic', '')}".strip()
            town_str = f" ({mapping['town']})" if mapping.get("town") else ""
            telegram_api.send_message(chat_id, None, f"👤 <b>Ваш привязанный профиль сайта рейтинга:</b>\n\n[ID {mapping['rating_player_id']}] <b>{fio}</b>{town_str}\n\n<i>Для смены отправьте <code>/setmyid <новое ID или ФИО></code> или привяжите в разделе «📋 Составы».</i>", formatted=True)
        else:
            telegram_api.send_message(chat_id, None, "У вас пока не привязан профиль сайта рейтинга.\n\nОтправьте <code>/setmyid <ваш ID рейтинга или ФИО></code> или привяжите в разделе «📋 Составы».", formatted=True)
        return True

    if text in ("/myteams", "/roster", "/miniapp", "/app"):
        telegram_api.set_chat_menu_button(chat_id=chat_id, text="📋 Составы")
        markup = helpers.get_roster_inline_markup(text="📋 Открыть составы")
        telegram_api.send_message(
            chat_id,
            None,
            "Для ввода и управления составами ваших команд нажмите кнопку ниже:",
            formatted=True,
            reply_markup=markup,
        )
        return True

    cmd_pm = text.split()[0].split("@")[0].lower() if text else ""
    if cmd_pm in ("/rosters", "/exportroster", "/csv"):
        handle_export_roster(chat_id)
        return True

    if text == "/help":
        help_text = build_help_text(chat_id, is_private=True)
        telegram_api.send_message(chat_id, None, help_text, formatted=True)
        return True

    return False


def command_handler(body):
    t0 = time.perf_counter()
    chat_id = None
    try:
        if body and "callback_query" in body:
            handle_callback_query(body["callback_query"])
            return ""

        if body and "poll" in body:
            print(
                f"Update Poll: {body['poll']['id']}, total votes: {body['poll']['total_voter_count']}"
            )
            options = body["poll"]["options"]
            for option in options:
                print(f"Option: {option['text']}, votes: {option['voter_count']}")
        if body and "poll_answer" in body:
            print(body["poll_answer"])

        msg_obj = body.get("message") or body.get("edited_message") if body else None
        is_edit = bool(body and "edited_message" in body)

        if msg_obj and "text" in msg_obj:
            msg = msg_obj
            msg_text = msg.get("text", "").strip()
            chat = msg.get("chat", {})
            from_user = msg.get("from", {})
            chat_id = chat.get("id")
            chat_type = chat.get("type", "group")
            chat_title = chat.get("title", "") or chat.get("username", "")
            user_id = from_user.get("id")
            username = from_user.get("username", "")
            first_name = from_user.get("first_name", "")
            last_name = from_user.get("last_name", "")
            msg_id = msg.get("message_id")
            msg_thread_id = msg.get("message_thread_id")

            if msg_text.startswith("/"):
                raw_parts = [s for s in msg_text.split() if not s.startswith("@")]
                cmd_name = raw_parts[0].split("@")[0].lower() if raw_parts else ""

                def _log_command_background(
                    c_id, u_id, m_text, c_type, c_title,
                    u_name, f_name, l_name, m_id, m_thread_id,
                    c_name, r_parts,
                ):
                    llm_date_str = None
                    try:
                        if c_name in ("/tourns", "/rtourns"):
                            date_input = " ".join(r_parts[1:]) if len(r_parts) > 1 else "сегодня"
                            tz = helpers.get_chat_timezone(c_id)
                            gem_dt, with_t = helpers.parse_date_gemini(date_input, tz)
                            if gem_dt:
                                llm_date_str = helpers._format_date_res(gem_dt, with_t)
                                leg_dt, leg_with_t = helpers.parse_date(date_input, tz)
                                if helpers._is_date_mismatch(leg_dt, leg_with_t, gem_dt, with_t):
                                    print(
                                        f"[DATE_PARSER_MISMATCH] Command '{c_name} {date_input}' (TZ: {tz}):\n"
                                        f"  Legacy -> {helpers._format_date_res(leg_dt, leg_with_t)}\n"
                                        f"  Gemini -> {llm_date_str}"
                                    )
                        elif c_name == "/poll" and len(r_parts) > 2:
                            date_input = " ".join(r_parts[2:])
                            tz = helpers.get_chat_timezone(c_id)
                            gem_dt, with_t = helpers.parse_date_gemini(date_input, tz)
                            if gem_dt:
                                llm_date_str = helpers._format_date_res(gem_dt, with_t)
                                leg_dt, leg_with_t = helpers.parse_date(date_input, tz)
                                if helpers._is_date_mismatch(leg_dt, leg_with_t, gem_dt, with_t):
                                    print(
                                        f"[DATE_PARSER_MISMATCH] Command '{c_name} {date_input}' (TZ: {tz}):\n"
                                        f"  Legacy -> {helpers._format_date_res(leg_dt, leg_with_t)}\n"
                                        f"  Gemini -> {llm_date_str}"
                                    )
                    except Exception as e:
                        print(f"Error extracting LLM date for command logging: {e}")

                    datastore.save_chat_command(
                        chat_id=c_id,
                        user_id=u_id,
                        text=m_text,
                        chat_type=c_type,
                        chat_title=c_title,
                        username=u_name,
                        first_name=f_name,
                        last_name=l_name,
                        message_id=m_id,
                        thread_id=m_thread_id,
                        llm_date=llm_date_str,
                    )
                    if c_id and c_title:
                        datastore.save_chat_title(c_id, c_title)

                threading.Thread(
                    target=_log_command_background,
                    args=(
                        chat_id,
                        user_id,
                        msg_text,
                        chat_type,
                        chat_title,
                        username,
                        first_name,
                        last_name,
                        msg_id,
                        msg_thread_id,
                        cmd_name,
                        raw_parts,
                    ),
                    daemon=True,
                ).start()

            if chat_type == "private":
                handled = handle_private_message(body)
                if handled:
                    return ""

            inp = [s for s in msg_text.split() if not s.startswith("@")]
            thread_id = None
            if (
                "is_forum" in chat
                and chat.get("is_forum")
            ):
                chat_config = datastore.get_chat_config(chat_id)
                if chat_config:
                    thread_id = chat_config.get("thread_id", None)
                else:
                    thread_id = msg_thread_id

            # Check testreg command
            if helpers.is_debug_allowed(user_id=user_id, chat_id=chat_id) and inp[0] == "/testreg":
                tourn_name = "Тестовый кубок сообщества"
                url = "https://rating.chgk.info/tournament/5000"
                representative_text = "Представитель: Тест Тестов"
                narrator_text = "Ведущий: Тест Ведущий"
                start_time = "сегодня в 19:00"
                sync_req_id = f"test_{int(time.time())}"
                
                msg_text = helpers.format_team_registration_text(
                    tourn_name, url, representative_text, narrator_text, start_time, [],
                    sync_req_id=sync_req_id, chat_id=chat_id
                )
                resp = telegram_api.send_message(int(chat_id), thread_id, msg_text, formatted=True)
                if resp and resp.ok:
                    res_data = resp.json().get("result", {})
                    message_id = res_data.get("message_id")
                    if message_id:
                        datastore.add_team_registration(
                            int(chat_id),
                            thread_id,
                            sync_req_id,
                            message_id,
                            tourn_name,
                            representative_text,
                            narrator_text,
                            start_time,
                            created_by_user_id=user_id,
                        )
                return ""

            # Check del command (admin only)
            if helpers.is_admin_user(user_id) and inp[0] == "/del":
                if "reply_to_message" in msg:
                    target_mid = msg["reply_to_message"]["message_id"]
                    telegram_api.delete_message(chat_id, target_mid)
                telegram_api.delete_message(chat_id, msg_id)
                return ""

            # Check react command (admin only)
            if helpers.is_admin_user(user_id) and inp[0] == "/react":
                if "reply_to_message" in msg:
                    target_mid = msg["reply_to_message"]["message_id"]
                    telegram_api.set_message_reaction(chat_id, target_mid, "❤️")
                telegram_api.delete_message(chat_id, msg_id)
                return ""

            # Check if this message is a reply to a team registration announcement or an edit of a registration
            reg = None
            if "reply_to_message" in msg and not is_edit:
                reply_msg_id = msg["reply_to_message"].get("message_id")
                reg = datastore.get_team_registration_by_msg(chat_id, reply_msg_id)

            if not reg and is_edit:
                candidate_reg = datastore.get_team_registration_by_team_msg(chat_id, msg_id)
                if candidate_reg:
                    teams_list = candidate_reg.get("teams", [])
                    if teams_list:
                        for t in teams_list:
                            if t.get("message_id") == msg_id and t.get("user_id") == user_id:
                                reg = candidate_reg
                                break
                    else:
                        reg = candidate_reg

            if reg:
                user_disp = username or f"{first_name} {last_name}".strip()
                raw_text = msg_text
                
                if raw_text.lower() in ("/unregister", "отмена") or raw_text.lower().startswith(("/unregister", "отмена")):
                    user_team = None
                    for t in reg.get("teams", []):
                        if t.get("user_id") == user_id:
                            user_team = t
                            break
                    if not helpers.can_unregister_team(reg, user_team):
                        return ""
                    updated_entity = datastore.unregister_team_in_ds(chat_id, reg["sync_req_id"], user_id)
                    if updated_entity is not None:
                        teams = updated_entity.get("teams", [])
                        url = f'https://rating.chgk.info/tournament/{reg.get("tourn_id") or reg.get("sync_req_id")}'
                        collect_rosters = helpers.get_chat_collect_rosters(chat_id)
                        new_text = helpers.format_team_registration_text(
                            reg.get("tourn_name", ""),
                            url,
                            reg.get("representative_text", ""),
                            reg.get("narrator_text", ""),
                            reg.get("start_time", ""),
                            teams,
                            include_roster_prompt=collect_rosters,
                            sync_req_id=reg.get("sync_req_id"),
                            chat_id=chat_id,
                        )
                        telegram_api.edit_message_text(chat_id, reg["message_id"], new_text)
                        telegram_api.set_message_reaction(chat_id, msg_id, "❤️")
                    return ""
                elif not raw_text.startswith("/"):
                    if not helpers.is_registration_open(reg):
                        return ""
                    if not helpers.is_valid_team_name(raw_text):
                        return ""
                    team_name = raw_text.strip()
                    updated_entity = datastore.register_team_in_ds(chat_id, reg["sync_req_id"], team_name, user_id, user_disp, message_id=msg_id)
                    if updated_entity:
                        teams = updated_entity.get("teams", [])
                        url = f'https://rating.chgk.info/tournament/{reg.get("tourn_id") or reg.get("sync_req_id")}'
                        collect_rosters = helpers.get_chat_collect_rosters(chat_id)
                        new_text = helpers.format_team_registration_text(
                            reg.get("tourn_name", ""),
                            url,
                            reg.get("representative_text", ""),
                            reg.get("narrator_text", ""),
                            reg.get("start_time", ""),
                            teams,
                            include_roster_prompt=collect_rosters,
                            sync_req_id=reg.get("sync_req_id"),
                            chat_id=chat_id,
                        )
                        telegram_api.edit_message_text(chat_id, reg["message_id"], new_text)
                        telegram_api.set_message_reaction(chat_id, msg_id, "❤️")

                        if not is_edit and collect_rosters and user_id and not datastore.has_user_started_bot(user_id):
                            if datastore.get_user_registration_reminders_count(user_id) < 3:
                                bot_username = helpers.get_bot_username()
                                link_url = f"https://t.me/{bot_username}?start=roster_{reg.get('sync_req_id')}_{chat_id}"
                                prompt_text = helpers.get_random_roster_prompt(link_url)
                                thread_id = msg_thread_id or reg.get("thread_id")
                                telegram_api.send_message(
                                    chat_id,
                                    thread_id,
                                    prompt_text,
                                    formatted=True,
                                    reply_to_message_id=msg_id,
                                )
                                datastore.increment_user_registration_reminders_count(user_id, username=username)
                    return ""

            if is_edit:
                # Edits to non-registration messages are ignored to avoid re-triggering commands
                return ""

            cmd = inp[0].split("@")[0].lower()

            if cmd.startswith("/unregister") or cmd in ("/отмена", "/cancel_reg"):
                sync_id = None
                if "_" in cmd:
                    parts = cmd.split("_", 1)
                    if parts[1].strip():
                        sync_id = parts[1].strip()
                elif len(inp) > 1 and inp[1].strip():
                    sync_id = inp[1].strip()

                reply_msg_id = msg.get("reply_to_message", {}).get("message_id") if "reply_to_message" in msg else None
                reg = None
                team_info = None
                if reply_msg_id:
                    reg = datastore.get_team_registration_by_msg(chat_id, reply_msg_id) or datastore.get_team_registration_by_team_msg(chat_id, reply_msg_id)

                if not reg:
                    reg, team_info = datastore.find_user_team_registration(chat_id, user_id, sync_req_id=sync_id)
                else:
                    for t in reg.get("teams", []):
                        if t.get("user_id") == user_id:
                            team_info = t
                            break

                if reg:
                    user_team = team_info
                    if not user_team:
                        for t in reg.get("teams", []):
                            if t.get("user_id") == user_id:
                                user_team = t
                                break
                    if not helpers.can_unregister_team(reg, user_team):
                        telegram_api.send_message(
                            chat_id,
                            msg_thread_id,
                            "Регистрация на данный турнир уже закрыта, отмена заявки невозможна.",
                            formatted=True,
                            reply_to_message_id=msg_id,
                        )
                        return ""
                    tname = team_info.get("display_name") or team_info.get("team_name", "Команда") if team_info else ""
                    updated_entity = datastore.unregister_team_in_ds(chat_id, reg["sync_req_id"], user_id)
                    if updated_entity is not None:
                        url = f'https://rating.chgk.info/tournament/{reg.get("tourn_id") or reg.get("sync_req_id")}'
                        collect_rosters = helpers.get_chat_collect_rosters(chat_id)
                        new_text = helpers.format_team_registration_text(
                            reg.get("tourn_name", ""),
                            url,
                            reg.get("representative_text", ""),
                            reg.get("narrator_text", ""),
                            reg.get("start_time", ""),
                            updated_entity.get("teams", []),
                            include_roster_prompt=collect_rosters,
                            sync_req_id=reg.get("sync_req_id"),
                            chat_id=chat_id,
                        )
                        telegram_api.edit_message_text(chat_id, reg["message_id"], new_text)
                        telegram_api.set_message_reaction(chat_id, msg_id, "❤️")
                        name_str = f" <b>«{html.escape(tname)}»</b>" if tname else ""
                        telegram_api.send_message(
                            chat_id,
                            msg_thread_id,
                            f"❌ Регистрация команды{name_str} отменена.",
                            formatted=True,
                            reply_to_message_id=msg_id,
                        )
                    return ""
                else:
                    telegram_api.send_message(
                        chat_id,
                        msg_thread_id,
                        "У вас нет активной зарегистрированной команды в этом чате.",
                        formatted=True,
                        reply_to_message_id=msg_id,
                    )
                    return ""

            if cmd in ("/tourns", "/rtourns"):
                if len(inp) <= 1 or not " ".join(inp[1:]).strip():
                    user_disp = username or f"{first_name} {last_name}".strip() or str(user_id)
                    debug.log("command_handler", t0, f"{cmd} without params from {user_disp} (user_id={user_id}, chat_id={chat_id})")
                    user_name = f"@{username}" if username else html.escape(f"{first_name} {last_name}".strip() or "Пользователь")
                    if not username and user_id:
                        user_name = f'<a href="tg://user?id={user_id}">{user_name}</a>'
                    telegram_api.send_formatted_message(
                        chat_id,
                        thread_id,
                        f"⚠️ {user_name}, пожалуйста, укажите дату или время для поиска турниров.\n\n"
                        f"<b>Примеры:</b>\n"
                        f"• <code>{cmd} сегодня</code>\n"
                        f"• <code>{cmd} завтра в 19:00</code>\n"
                        f"• <code>{cmd} в субботу</code>\n"
                        f"• <code>{cmd} 15.08</code>",
                        reply_to_message_id=msg_id,
                    )
                    return ""

                date_str = " ".join(inp[1:])
                tourn_date, with_time = helpers.parse_date(
                    date_str, helpers.get_chat_timezone(chat_id)
                )
                if with_time:
                    header = f"Доступно на {tourn_date.strftime('%d.%m.%Y %H:%M')}:"
                else:
                    header = f"Доступно на {tourn_date.strftime('%d.%m.%Y')}:"
                played_tourns = {}
                chat_config = datastore.get_chat_config(chat_id)
                if chat_config and "venues" in chat_config:
                    for venue_id in chat_config["venues"]:
                        played_tourns.update(
                            datastore.get_played_tourns(venue_id, chat_id)
                        )
                only_rated = cmd == "/rtourns"
                tourns_list = rating_api.get_tourns(
                    tourn_date,
                    played_tourns,
                    chat_id,
                    with_time=with_time,
                    only_rated=only_rated,
                    chat_config=chat_config,
                )
                tourns_to_show, tourns_to_save = helpers.get_tourns_representations(
                    tourns_list
                )
                datastore.store_data(chat_id, tourns_to_save)
                if tourns_to_show:
                    telegram_api.send_multi_message(
                        chat_id,
                        thread_id,
                        [header] + [f"{i+1}. {e}" for i, e in enumerate(tourns_to_show)],
                    )
                else:
                    telegram_api.send_formatted_message(
                        chat_id,
                        thread_id,
                        f"{header}\n<i>Турниров не найдено.</i>",
                    )
            elif cmd == "/print" and len(inp) > 1:
                tourns = datastore.fetch_data(chat_id)
                telegram_api.send_message(chat_id, thread_id, tourns[int(inp[1]) - 1])
            elif cmd in ("/stop", "/cancel"):
                message_id = None
                if "reply_to_message" in body["message"]:
                    message_id = body["message"]["reply_to_message"]["message_id"]
                task, multiple_candidates = datastore.pop_task(chat_id, message_id)
                print(task)
                tourn_ids = []
                if task:
                    tourn_ids = task.get("tourn_ids", [])
                    message_id = task.get("message_id", None)
                if message_id:
                    telegram_api.finalize_poll(
                        chat_id,
                        thread_id,
                        message_id,
                        tourn_ids,
                        with_results=(cmd == "/stop"),
                        multiple_candidates=multiple_candidates,
                    )
                else:
                    if multiple_candidates:
                        telegram_api.send_message(
                            chat_id,
                            thread_id,
                            "Ошибка: несколько открытых голосований. Пожалуйста, используйте команду в ответ на сообщение с голосованием.",
                        )
                    else:
                        telegram_api.send_message(
                            chat_id,
                            thread_id,
                            "Ошибка: не найдено открытых голосований. Если такие есть, пожалуйста, используйте команду в ответ на сообщение с голосованием.",
                        )
            elif cmd == "/poll" and len(inp) > 1:
                tourns = datastore.fetch_data(chat_id)
                user_chosen_idxs = [int(i) - 1 for i in inp[1].split(",") if i]
                if not all(0 <= idx < len(tourns) for idx in user_chosen_idxs):
                    telegram_api.send_message(
                        chat_id,
                        thread_id,
                        "Ошибка: неверные номера турниров в списке.",
                    )
                    return ""
                user_chosen_tourns = [tourns[idx] for idx in user_chosen_idxs]
                filtered_tourns = []
                filtered_tourn_ids = []
                for tourn in user_chosen_tourns:
                    if tourn not in filtered_tourns:
                        if isinstance(tourn, dict):
                            filtered_tourns.append(tourn["name"])
                            filtered_tourn_ids.append(tourn["id"])
                        else:
                            filtered_tourns.append(tourn)
                chosen_tourns = filtered_tourns[
                    : (10 - helpers.COMMON_POLL_OPTIONS.__len__())
                ]
                chosen_tourns = chosen_tourns + helpers.COMMON_POLL_OPTIONS
                closing_time = None
                if len(inp) > 2:
                    title = " ".join(inp[2:])
                    split_title = title.lower().split("до")
                    if len(split_title) > 1:
                        closing_time, _ = helpers.parse_date(
                            split_title[1], helpers.get_chat_timezone(chat_id)
                        )
                else:
                    title = "Выбираем"
                resp = telegram_api.create_game_poll(
                    chat_id, thread_id, title, chosen_tourns
                )
                if resp.ok:
                    message = resp.json()
                    if "result" in message and "message_id" in message["result"]:
                        message_id = message["result"]["message_id"]
                        telegram_api.pin_message(chat_id, thread_id, message_id)
                        with_results = True
                        if not closing_time:
                            closing_time = helpers.get_default_poll_closing_time()
                            with_results = False
                        end_time_ts = int(closing_time.timestamp())
                        datastore.add_task(
                            chat_id,
                            message_id,
                            end_time_ts,
                            filtered_tourn_ids[:8],
                            with_results,
                        )
            elif cmd == "/feedback":
                resp = telegram_api.create_feedback_poll(chat_id, thread_id)
            elif cmd == "/settimezone" and len(inp) > 1:
                datastore.update_chat_config(chat_id, thread_id, timezone=inp[1])
            elif cmd == "/setvenues" and len(inp) > 1:
                datastore.update_chat_config(chat_id, thread_id, venues=inp[1])
                chat_cfg = datastore.get_chat_config(chat_id)
                if chat_cfg and "venues" in chat_cfg:
                    for vid in chat_cfg["venues"]:
                        helpers.trigger_venue_sync(vid)
            elif cmd == "/setmindifficulty" and len(inp) > 1:
                datastore.update_chat_config(chat_id, thread_id, min_difficulty=float(inp[1]))
            elif cmd == "/setmaxdifficulty" and len(inp) > 1:
                datastore.update_chat_config(chat_id, thread_id, max_difficulty=float(inp[1]))
            elif cmd == "/setregisterteams" and len(inp) > 1:
                enabled = inp[1].lower() in ("1", "true", "вкл", "on", "enable", "да")
                datastore.update_chat_config(chat_id, thread_id, register_teams=enabled)
                status_str = "включена" if enabled else "выключена"
                telegram_api.send_message(
                    chat_id,
                    thread_id,
                    f"Регистрация команд: {status_str}",
                )
            elif cmd in ("/setcollectrosters", "/setrosters") and len(inp) > 1:
                enabled = inp[1].lower() in ("1", "true", "вкл", "on", "enable", "да")
                datastore.update_chat_config(chat_id, thread_id, collect_rosters=enabled)
                status_str = "включен" if enabled else "выключен"
                telegram_api.send_message(
                    chat_id,
                    thread_id,
                    f"Ввод составов: {status_str}",
                )
                if enabled:
                    chat_cfg = datastore.get_chat_config(chat_id)
                    if chat_cfg and "venues" in chat_cfg:
                        for vid in chat_cfg["venues"]:
                            helpers.trigger_venue_sync(vid)
            elif cmd in ("/rosters", "/exportroster", "/csv"):
                handle_export_roster(chat_id, thread_id)
                return ""
            elif cmd == "/help":
                help_text = build_help_text(chat_id, is_private=(chat_id > 0))
                telegram_api.send_message(chat_id, thread_id, help_text, formatted=True)
                return ""
            elif inp[0] in ("/role", "/setrole", "/testrole"):
                if not helpers.is_debug_allowed(user_id=user_id, chat_id=chat_id):
                    return ""
                if len(inp) > 1:
                    raw_role = inp[1].lower().strip()
                    role_map = {
                        "admin": "admin",
                        "админ": "admin",
                        "rep": "rep",
                        "representative": "rep",
                        "орг": "rep",
                        "представитель": "rep",
                        "player": "player",
                        "игрок": "player",
                        "captain": "player",
                        "капитан": "player",
                        "guest": "guest",
                        "гость": "guest",
                        "new": "guest",
                        "auto": "auto",
                        "reset": "auto",
                        "сброс": "auto",
                        "авто": "auto",
                    }
                    target_role = role_map.get(raw_role, raw_role)
                    datastore.set_user_test_role(user_id, target_role)
                    role_labels = {
                        "admin": "👑 Администратор (все турниры и все команды)",
                        "rep": "🏛 Представитель (все команды турниров площадки)",
                        "player": "👥 Команда (только своя команда)",
                        "guest": "👤 Гость / Новый пользователь (пустой экран без регистраций)",
                        "auto": "🔄 Автоматически (реальная роль)",
                    }
                    label = role_labels.get(target_role, target_role)
                    markup = helpers.get_roster_inline_markup(text="📋 Открыть составы") if chat_id > 0 else None
                    telegram_api.send_message(
                        chat_id,
                        thread_id,
                        f"🎭 <b>Режим тестирования роли изменен:</b>\n{label}\n\n<i>Откройте или обновите раздел «📋 Составы» для проверки.</i>",
                        formatted=True,
                        reply_markup=markup,
                    )
                else:
                    cur = datastore.get_user_test_role(user_id) or "auto"
                    msg = (
                        f"🎭 <b>Текущий режим роли:</b> <code>{cur}</code>\n\n"
                        f"<b>Доступные режимы:</b>\n"
                        f"• <code>/role admin</code> — 👑 Администратор (видит абсолютно все)\n"
                        f"• <code>/role rep</code> — 🏛 Представитель (видит все команды площадки)\n"
                        f"• <code>/role player</code> — 👥 Команда (видит только свою команду)\n"
                        f"• <code>/role guest</code> — 👤 Гость/Новичок (пустой список турниров)\n"
                        f"• <code>/role auto</code> — 🔄 Сбросить режим к реальной роли"
                    )
                    telegram_api.send_message(chat_id, thread_id, msg, formatted=True)
                return ""
            elif inp[0] == "/debug":
                if not helpers.is_debug_allowed(user_id=user_id, chat_id=chat_id):
                    return ""
                if len(inp) > 1:
                    enabled = inp[1].lower() in ("1", "true", "вкл", "on", "enable")
                    debug.set_debug(enabled)
                    telegram_api.send_message(chat_id, thread_id, f"Debug mode: {'enabled' if enabled else 'disabled'}")
                else:
                    is_on = debug.get_debug()
                    telegram_api.send_message(chat_id, thread_id, f"Debug mode: {'enabled' if is_on else 'disabled'}")
    except Exception as e:
        print(f"Error in command processing {e}")
        print(traceback.format_exc())
    debug.log("command_handler", t0, f"chat_id={chat_id}")
    return ""
