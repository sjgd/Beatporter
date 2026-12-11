"""Module to manage Spotify queries."""

import asyncio
import gc
import logging
import re
import socket
import webbrowser
from datetime import UTC, datetime
from difflib import SequenceMatcher
from typing import ClassVar, TypedDict, cast

import numpy as np
import pandas as pd
import spotipy
from spotipy import SpotifyException, oauth2
from spotipy.oauth2 import CacheFileHandler

from src.config import (
    add_at_top_playlist,
    client_id,
    client_secret,
    digging_mode,
    folder_path,
    playlist_description,
    redirect_uri,
    scope,
    silent_search,
    username,
)
from src.configure_logging import configure_logging
from src.models import BeatportTrack
from src.search_utils import clean_track_name
from src.utils import append_to_hist_file, load_hist_file


def _get_history_for_digging(digging_mode: str, playlist_id: str | None) -> pd.DataFrame:
    """Get history for digging mode."""
    if digging_mode == "all":
        # Don't cache the full history file to save memory
        return load_hist_file(playlist_id=None, allow_empty=True, cache=False)
    return load_hist_file(playlist_id=playlist_id, allow_empty=True)


class PlaylistDescription(TypedDict):
    """TypedDict for Spotify playlist description."""

    description: str


# import json
# import sys
# from time import sleep, time

configure_logging()
logger = logging.getLogger("spotify_utils")

TRACKS_DICT_NAMES = ["id", "duration_ms", "href", "name", "popularity", "uri", "artists"]
handler = CacheFileHandler(cache_path=f"{folder_path}/.spotify_cache")
sp_oauth = oauth2.SpotifyOAuth(
    client_id, client_secret, redirect_uri, cache_handler=handler, scope=scope
)

# def do_spotify_oauth() -> dict:
#     """Authenticate to Spotify.

#     Returns:
#         dict: The Spotify token information.

#     """
#     TOKEN_PATH = ROOT_PATH + "data/token.json"
#     try:
#         with open(TOKEN_PATH) as fh:
#             token = fh.read()
#         token = json.loads(token)
#     except Exception:
#         token = None
#     if token:
#         if int(time()) > (
#             token["expires_at"] - 60
#         ):  # Take 60s margin to avoid timeout while searching
#             logger.info("[+][+] Refreshing Spotify token")
#             token = sp_oauth.refresh_access_token(token["refresh_token"])
#     else:
#         authorization_code = asyncio.run(async_get_auth_code())
#         logger.info(authorization_code)
#         if not authorization_code:
#             logger.info(
#                 "[!] Unable to authenticate to Spotify."
#                 "  Couldn't get authorization code"
#             )
#             sys.exit(-1)
#         token = sp_oauth.get_access_token(authorization_code)
#     if not token:
#         logger.info("[!] Unable to authenticate to Spotify."
#                     "  Couldn't get access token.")
#         sys.exit(-1)
#     try:
#         with open(TOKEN_PATH, "w+") as fh:
#             fh.write(json.dumps(token))
#     except Exception:
#         logger.info("[!] Unable to to write token object to disk.  This is non-fatal.")
#     return token


# token_info = do_spotify_oauth()
# spotify_ins = spotipy.Spotify(
#     auth=token_info["access_token"], requests_timeout=15, retries=3, backoff_factor=15
# )
class SpotifyClient:
    """Singleton for Spotify client to ensure session reuse without global variables."""

    _instance: ClassVar[spotipy.Spotify | None] = None
    _playlists_cache: ClassVar[dict[str, str] | None] = None

    @classmethod
    def get_instance(cls) -> spotipy.Spotify:
        """Get the shared Spotify client instance, creating it if necessary."""
        if cls._instance is None:
            cls._instance = spotipy.Spotify(
                auth_manager=sp_oauth,
                requests_timeout=20,
                retries=5,
                backoff_factor=30,
            )
        return cls._instance

    @classmethod
    def get_cached_playlist_id(cls, playlist_name: str) -> str | None:
        """Get playlist ID from cache, fetching all playlists if cache is empty."""
        if cls._playlists_cache is None:
            cls.refresh_playlists_cache()
        return cls._playlists_cache.get(playlist_name) if cls._playlists_cache else None

    @classmethod
    def refresh_playlists_cache(cls) -> None:
        """Fetch all user playlists and populate the cache."""
        logger.debug("Refreshing Spotify playlists cache...")
        spotify_ins = cls.get_instance()
        cache = {}
        try:
            playlists = spotify_ins.current_user_playlists()
            while playlists:
                for playlist in playlists["items"]:
                    if playlist["owner"]["id"] == username:
                        cache[playlist["name"]] = playlist["id"]
                playlists = spotify_ins.next(playlists) if playlists["next"] else None
            cls._playlists_cache = cache
            logger.debug(f"Cache refreshed with {len(cache)} playlists.")
        except Exception as e:
            logger.warning(f"Failed to refresh playlists cache: {e}")
            cls._playlists_cache = cache if cache else None


def spotify_auth(verbose_aut: bool = False) -> spotipy.Spotify:
    """Authenticate to Spotify and return a shared instance.

    Args:
        verbose_aut (bool): Whether to enable verbose logging.

    Returns:
        spotipy.Spotify: The Spotify instance.
    """
    return SpotifyClient.get_instance()


def similar(a: str, b: str) -> float:
    """Compute similarity between two strings.

    Args:
        a (str): The first string.
        b (str): The second string.

    Returns:
        float: A similarity ratio between 0 and 1.

    """
    return SequenceMatcher(None, str(a), str(b)).ratio()


def listen_for_callback_code() -> str:
    """Listen for the Spotify callback code.

    Returns:
        str: The Spotify authorization code.

    """
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", int(redirect_uri.split(":")[-1])))
    s.listen(1)
    while True:
        connection, _ = s.accept()
        buf = str(connection.recv(1024))
        if len(buf) > 0:
            break
    start_code = buf.find("?code=") + 6
    end_code = buf.find(" ", start_code)
    if "&" in buf[start_code:end_code]:
        end_code = buf.find("&")
    return buf[start_code:end_code]


async def get_spotify_auth_code() -> None:
    """Get Spotify authorization code."""
    auth_url = sp_oauth.get_authorize_url()
    webbrowser.open(auth_url)


async def async_get_auth_code() -> str:
    """Get Spotify authorization code asynchronously.

    Returns:
        str: The Spotify authorization code.

    """
    task = asyncio.create_task(get_spotify_auth_code())
    await task
    return listen_for_callback_code()


def get_all_playlists() -> list:
    """Get all playlists.

    Returns:
        list: List of playlists.

    """
    spotify_ins = spotify_auth()
    playlists_pager = spotify_ins.current_user_playlists()
    playlists = playlists_pager["items"]
    while playlists_pager["next"]:
        playlists_pager = spotify_ins.next(playlists_pager)
        playlists.extend(playlists_pager["items"])
    return playlists


def create_playlist(playlist_name: str) -> str:
    """Create a new playlist.

    Args:
        playlist_name (str): The name of the playlist.

    Returns:
        str: The ID of the created playlist.

    """
    # TODO export parameter description
    spotify_ins = spotify_auth()
    playlist = spotify_ins.user_playlist_create(
        username, playlist_name, description=playlist_description
    )
    return playlist["id"]


def get_playlist_id(playlist_name: str) -> str | None:
    """Get playlist ID by name.

    Args:
        playlist_name (str): The name of the playlist.

    Returns:
        str: The ID of the playlist or None if not found.

    """
    # Use cache first
    playlist_id = SpotifyClient.get_cached_playlist_id(playlist_name)
    if playlist_id:
        return playlist_id

    # If not found, it might be new, try a targeted search once
    spotify_ins = SpotifyClient.get_instance()
    logger.debug(
        f"Playlist '{playlist_name}' not in cache, double-checking with search..."
    )
    try:
        search_results = spotify_ins.search(
            q=f'"{playlist_name}"', type="playlist", limit=10
        )
        if search_results and "playlists" in search_results:
            for playlist in search_results["playlists"]["items"]:
                if (playlist["owner"]["id"] == username) and (
                    playlist["name"] == playlist_name
                ):
                    # Found it, update cache and return
                    if SpotifyClient._playlists_cache is not None:
                        SpotifyClient._playlists_cache[playlist_name] = playlist["id"]
                    return playlist["id"]
    except Exception as e:
        logger.debug(f"Search double-check failed for '{playlist_name}': {e}")

    return None


def find_playlist_chart_label(playlist_name: str) -> dict:
    """Find a playlist by name, creating it if it doesn't exist.

    The playlist name is prefixed with the value of playlist_prefix from config.
    """
    from src.config import playlist_prefix

    prefixed_playlist_name = f"{playlist_prefix}{playlist_name}"
    playlist_id = get_playlist_id(prefixed_playlist_name)

    if playlist_id is None:
        logger.warning(
            f'\t[!] Playlist "{prefixed_playlist_name}" does not exist, creating it.'
        )
        playlist_id = create_playlist(prefixed_playlist_name)

    return {"name": prefixed_playlist_name, "id": playlist_id}


def do_durations_match(
    source_track_duration: int,
    found_track_duration: int,
    silent: bool = silent_search,
    debug_duration: bool = False,
) -> bool:
    """Check if durations match.

    Args:
        source_track_duration (int): Duration of the source track.
        found_track_duration (int): Duration of the found track.
        silent (bool): Whether to suppress logging output.
        debug_duration (bool): Whether to enable debug logging.

    Returns:
        bool: True if durations match, False otherwise.

    """
    if source_track_duration == found_track_duration:
        if not silent:
            logger.info("\t\t\t\t[+] Durations match")
        return True
    else:
        if not silent and debug_duration:
            logger.info("\t\t\t\t[!] Durations do not match")
        return False


def most_popular_track(tracks: list) -> str | None:
    """Find the most popular track.

    Args:
        tracks (list): List of tracks.

    Returns:
        str: The ID of the most popular track.

    """
    # Popularity does not always yield the correct result
    high_score = -1
    winner = None
    for track in tracks:
        if track["popularity"] > high_score:
            winner = track["id"]
            high_score = track["popularity"]
    return winner


def tracks_similarity(
    source_track: BeatportTrack,
    found_tracks: list[dict],
    debug_comp: bool = False,
) -> list:
    """Compute similarity between tracks.

    Args:
        source_track (dict): Source track.
        found_tracks (list): List of found tracks.
        debug_comp (bool): Whether to enable debug logging.

    Returns:
        list: List of similarity scores.

    """
    artist_similar = []
    track_n_similar = []
    duration_similar = []

    for track in found_tracks:
        # artist_r = track.artists[0][
        #     "name"
        # ]  # ", ".join([artist["name"] for artist in track.artists])
        artist_match = []
        for artist_s in source_track.artists:  # ", ".join(source_track.artists)
            for artist_r in track["artists"]:
                artist_match.append(similar(artist_s.lower(), artist_r["name"].lower()))
                if debug_comp:
                    logger.info(
                        "\t\t\t[+] {} vs {}: {}".format(
                            artist_s, artist_r["name"], artist_match[-1]
                        )
                    )
        sim_artists = max(artist_match)

        artist_similar.append(sim_artists)

        track_n_s = source_track.name + (
            "" if not source_track.mix else f" - {source_track.mix}"
        )
        track_n_r = track["name"]
        sim_name = similar(track_n_s, track_n_r)
        if debug_comp:
            logger.info(
                f"\t\t\t[+] {track_n_s.lower()} vs {track_n_r.lower()}: {sim_name}"
            )
        track_n_similar.append(sim_name)

        duration_s = source_track.duration_ms
        duration_r = track["duration_ms"]
        try:
            sim_duration = duration_r / duration_s
        except Exception as e:
            logger.warning(f"track {source_track!s} has duration error {e}")
        sim_duration = 1  # TODO: remove this
        # if debug_comp:
        #     logger.info(
        #         "\t\t\t[+] {} vs {}: {}".format(duration_s, duration_r, sim_duration)
        #     )
        duration_similar.append(sim_duration)
        if debug_comp:
            logger.info("-")

        tracks_sim = [
            a * n * d
            for a, n, d in zip(artist_similar, track_n_similar, duration_similar)
        ]

    return tracks_sim


def _get_duration_matches(
    source_track: BeatportTrack,
    found_tracks: list[dict],
    silent: bool,
    debug_duration: bool,
) -> list[dict]:
    duration_matches = []
    for track in found_tracks:
        if do_durations_match(
            source_track.duration_ms,
            track["duration_ms"],
            silent=silent,
            debug_duration=debug_duration,
        ):
            duration_matches.append(track)
    return duration_matches


def _get_best_similarity_match(
    source_track: BeatportTrack,
    found_tracks: list[dict],
    silent: bool,
    match_threshold: float,
    debug_comp: bool,
) -> str | None:
    tracks_sim = tracks_similarity(source_track, found_tracks, debug_comp)
    tracks_sim_a = np.array(tracks_sim)
    if any(tracks_sim_a >= match_threshold):
        max_value = max(tracks_sim)
        max_index = tracks_sim.index(max_value)
        best_sim_id = found_tracks[max_index]["id"]
        if not silent:
            logger.info(
                "\t\t\t[+] Multiple matches with more than 85%:"
                f" {sum(tracks_sim_a >= match_threshold)}, "
                f"max:{max_value}, ID: {best_sim_id}"
            )
        return best_sim_id
    else:
        if not silent:
            logger.info("\t\t\t[+] No good match found, skipping")
        return None


def best_of_multiple_matches(
    source_track: BeatportTrack,
    found_tracks: list[dict],
    silent: bool = silent_search,
) -> str | None:
    """Find the best match among multiple tracks.

    Args:
        source_track (dict): Source track.
        found_tracks (list): List of found tracks.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: ID of the best match.

    """
    # Only one diff in letter case is only 85% similarity
    match_threshold = 0.85
    debug_duration = False
    debug_comp = False  # Will show the comparison score between the tracks

    duration_matches = _get_duration_matches(
        source_track, found_tracks, silent, debug_duration
    )

    if len(duration_matches) == 1:
        best_track = duration_matches[0]
        tracks_sim = tracks_similarity(source_track, [best_track])
        if tracks_sim[0] >= match_threshold:
            if not silent:
                logger.info(
                    "\t\t\t[+] Only one exact match with matching duration, "
                    f"going with that one: {best_track['id']}"
                )
            return best_track["id"]
        else:
            if not silent:
                logger.info(
                    "\t\t\t[+] Only one exact match with matching duration, "
                    f"but similarity is too low {tracks_sim[0]}:"
                    f" {get_track_detail(best_track['id'])}"
                )
    # TODO: Popularity does not always yield the correct result
    best_sim_id = _get_best_similarity_match(
        source_track, found_tracks, silent, match_threshold, debug_comp
    )
    if best_sim_id:
        return best_sim_id

    # Keep alternative, could use if multiple matches with same score
    best_track_id = most_popular_track(found_tracks)

    if not silent:
        logger.info(
            "\t\t\t[+] Multiple exact matches with matching durations,"
            f" going with the most popular one: {best_track_id}"
        )
    return best_track_id


def search_wrapper(query: str, logger: logging.Logger = logger) -> dict:
    """Search for a track on Spotify.

    Args:
        query (str): Search query.
        logger (logging.Logger): Logger instance.

    Returns:
        dict: Search results.

    """
    if len(query) > 250:
        logger.debug(f"Skipping search — query exceeds 250 chars: {query[:80]}...")
        return {"tracks": {"items": []}}
    spotify_ins = spotify_auth()
    logger.setLevel(logging.FATAL)
    result: dict = {"tracks": {"items": []}}
    try:
        result = spotify_ins.search(query)
    except SpotifyException as e:
        logger.setLevel(logging.INFO)
        if e.http_status == 404 or (e.http_status == 400 and e.code == -1):
            # Return empty result
            return {"tracks": {"items": []}}
        else:
            pass
    except Exception as e:
        logger.setLevel(logging.INFO)
        logger.warning(f"NEW exception: {e!s}")
    logger.setLevel(logging.INFO)
    return result


def _perform_track_search(
    query_description: str,
    query: str,
    track: BeatportTrack,
    silent: bool,
) -> str | None:
    if not silent:
        logger.info(query_description)
        logger.info(f"\t[+] Search Query: {query}")
    search_results = search_wrapper(query)
    if len(search_results["tracks"]["items"]) == 1:
        track_id = search_results["tracks"]["items"][0]["id"]
        if not silent:
            logger.info(f"\t\t[+] Found an exact match: {track_id}")
        do_durations_match(
            track.duration_ms, search_results["tracks"]["items"][0]["duration_ms"]
        )
        return track_id

    if len(search_results["tracks"]["items"]) > 1:
        if not silent:
            logger.info(
                "\t\t\t[+] Found multiple exact matches ({})".format(
                    len(search_results["tracks"]["items"])
                )
                + "."
            )
        return best_of_multiple_matches(track, search_results["tracks"]["items"])
    return None


def search_for_track(track: BeatportTrack, silent: bool = silent_search) -> str | None:
    """Search for a track on Spotify.

    Args:
        track (dict): Track to search for.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: Track ID if found, otherwise None.

    """
    # TODO: This is repetitive, can probably refactor but works for now
    if not silent:
        logger.info(
            "[+] Searching for track: {}{}by {} on {}".format(
                track.name,
                " " if not track.mix else f" ({track.mix}) ",
                ", ".join(track.artists),
                track.release,
            )
        )

    # Search with Title, Mix, Artists, and Release / Album
    query = "{}{}{} {}".format(
        track.name,
        " " if not track.mix else f" {track.mix} ",
        " ".join(track.artists),
        track.release,
    )
    track_id = _perform_track_search(
        "\t\t[+] Searching with name, mix, artists, and release.",
        query,
        track,
        silent,
    )
    if track_id:
        return track_id

    # Not enough results, search w/o release
    if not silent:
        logger.info(
            "\t\t[+] No exact matches on name, mix, artists, and release."
            "  Trying without release."
        )  # Search with Title, Mix, and Artists
    query = "{}{}{}".format(
        track.name,
        " " if not track.mix else f" {track.mix} ",
        " ".join(track.artists),
    )
    track_id = _perform_track_search(
        "\t\t[+] No exact matches on name, mix, and artists."
        " Trying without mix, but with release.",
        query,
        track,
        silent,
    )
    if track_id:
        return track_id

    # Not enough results, search w/o mix, but with release
    if not silent:
        logger.info(
            "\t\t[+] No exact matches on name, mix, and artists."
            " Trying without mix, but with release."
        )
    query = "{} {} {}".format(track.name, " ".join(track.artists), track.release)
    track_id = _perform_track_search(
        "\t\t[+] No exact matches on name, artists, and release."
        " Trying with just name and artists.",
        query,
        track,
        silent,
    )
    if track_id:
        return track_id

    # Not enough results, search w/o mix or release
    if not silent:
        logger.info(
            "\t\t[+] No exact matches on name, artists, and release."
            " Trying with just name and artists."
        )
    query = "{} {}".format(track.name, " ".join(track.artists))
    track_id = _perform_track_search(
        "\t\t[+] No exact matches on name and artists v1.",
        query,
        track,
        silent,
    )
    if track_id:
        return track_id

    logger.info(
        "\t\t[+] No exact matches on name and artists v1 : {} - {}{}".format(
            track.artists[0],
            track.name,
            "" if not track.mix else f" - {track.mix}",
        )
    )
    logger.info("\t[!] Could not find this song on Spotify!")
    return None


def parse_search_results_spotify(
    search_results: dict, track: BeatportTrack, silent: bool = silent_search
) -> str | None:
    """Parse Spotify search results.

    Args:
        search_results (dict): Spotify API search results.
        track (dict): Track to search for.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: Track ID if found, otherwise None.

    """
    track_id = None

    if len(search_results["tracks"]["items"]) == 1:
        best_track = search_results["tracks"]["items"][0]
        tracks_sim = tracks_similarity(track, [best_track])
        if tracks_sim[0] > 0.9:
            if not silent:
                logger.info(
                    "\t\t\t[+] Only one exact match from search: {} - {}".format(
                        get_track_detail(best_track["id"]), best_track["id"]
                    )
                )
            return best_track["id"]
        else:
            if not silent:
                logger.info(
                    "\t\t\t[+] Only one exact match with matching duration,"
                    " but similarity is too low {}: {}".format(
                        tracks_sim[0], get_track_detail(best_track["id"])
                    )
                )

    if len(search_results["tracks"]["items"]) > 1:
        if not silent:
            logger.info(
                "\t\t[+] Found multiple exact matches ({}).".format(
                    len(search_results["tracks"]["items"])
                )
            )
        return best_of_multiple_matches(track, search_results["tracks"]["items"])

    return track_id


def parse_track_regex_beatport(track: BeatportTrack) -> list:
    """Parse track name and mix using regular expressions.

    Args:
        track (dict): Track dictionary.

    Returns:
        list: List of modified track dictionaries.

    """
    tracks_out = []

    # Method 1
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    track_out.name = re.sub(
        r"\W", " ", track_out.name
    )  # Remove special characters as they are not handled by Spotify API

    tracks_out.append(track_out)

    # Method 2
    # Remove feat, special char and mixes
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    # track_out.name = re.sub(
    #     r"[^\w\s]", "", track_out.name
    # )  # Remove special characters as they are not handled by Spotify API
    if re.search("[O|o]riginal [M|m]ix", track_out.mix):
        # Remove original mix as not used in Spotify
        # TODO add track duration check in similarity
        track_out.mix = None
    if track_out.mix == "Extended Mix":
        # Remove Extended Mix as not used in Spotify
        # TODO add track duration check in similarity
        track_out.mix = None

    tracks_out.append(track_out)

    # Method 3
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    track_out.name = re.sub(
        r"[^\w\s]", "", track_out.name
    )  # Remove special characters as they are not handled by Spotify API

    tracks_out.append(track_out)

    # Method 4
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    track_out.name = re.sub(
        r"[^\w\s]", "", track_out.name
    )  # Remove special characters as they are not handled by Spotify API
    track_out.mix = re.sub("[R|r]emix", "mix", track_out.mix)  # Change remix
    track_out.mix = re.sub("[M|m]ix", "Remix", track_out.mix)  # Change to remix

    tracks_out.append(track_out)

    # Method 5
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    track_out.name = re.sub(
        r"[^\w\s]", "", track_out.name
    )  # Remove special characters as they are not handled by Spotify API
    track_out.mix = re.sub(
        "[M|m]ix", "", track_out.mix
    )  # Remove special characters as they are not handled by Spotify API

    tracks_out.append(track_out)

    # Method 6
    # Remove feat, special char and replace mixes with radio edit
    # as often exists on Spotify only
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    # track_out.name = re.sub(
    #     r"[^\w\s]", "", track_out.name
    # )  # Remove special characters as they are not handled by Spotify API
    if re.search("[O|o]riginal [M|m]ix", track_out.mix):
        # Remove original mix as not used in Spotify
        # TODO add track duration check in similarity
        track_out.mix = "Radio Edit"
    if track_out.mix == "Extended Mix":
        # Remove Extended Mix as not used in Spotify
        # TODO add track duration check in similarity
        track_out.mix = "Radio Edit"

    # Method 7
    # Remove feat, special char and replace mixes with radio edit
    # as often exists on Spotify only
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    track_out.mix = "Edit"
    tracks_out.append(track_out)

    # Method 8
    # Remove feat, special char and replace mixes with radio edit
    # as often exists on Spotify only
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = re.sub(
        r"(\s*(Feat|feat|Ft|ft)\. [\w\s]*$)", "", track_out.name
    )  # Remove feat info, mostly not present in spotify
    track_out.mix = "Radio-Edit"
    tracks_out.append(track_out)

    # Method 9
    # Remove feat, special char and replace mixes with radio edit
    # as often exists on Spotify only
    track_out = track.model_copy()  # Otherwise modifies the dict
    track_out.name = clean_track_name(track_out.name)
    track_out.mix = ""
    # tracks_out.append(track_out)

    return tracks_out


def add_space(match: re.Match) -> str:
    """Add a space before the matched string.

    Args:
        match (re.Match): The matched string.

    Returns:
        str: The modified string with a space added.

    """
    return " " + match.group()


def query_track_album_label(
    track_name: str, artist: str, track_: BeatportTrack, silent: bool = silent_search
) -> str:
    """Generate a Spotify search query with track name, artist, album, and label.

    Args:
        track_name (str): Track name.
        artist (str): Artist name.
        track_ (dict): Track dictionary.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: Search query string.

    """
    # Search with Title, Mix, Artist, Release / Album and Label
    if not silent:
        logger.info(
            f"\t[+] Searching for track: {track_name} by {artist}"
            f" on {track_.release} on {track_.label} label"
        )
    return (
        f'track:"{track_name}" artist:"{artist}" '
        f'album:"{track_.release}" label:"{track_.label}"'
    )


def query_track_label(
    track_name: str, artist: str, track_: BeatportTrack, silent: bool = silent_search
) -> str:
    """Generate a Spotify search query with track name, artist, and label.

    Args:
        track_name (str): Track name.
        artist (str): Artist name.
        track_ (dict): Track dictionary.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: Search query string.

    """
    # Search with Title, Mix, Artist and Label, w/o Release / Album
    if not silent:
        logger.info(
            f"[+]\tSearching for track: {track_name} by {artist} on {track_.label} label"
        )
    return f'track:"{track_name}" artist:"{artist}" label:"{track_.label}"'


def query_track_album(
    track_name: str, artist: str, track_: BeatportTrack, silent: bool = silent_search
) -> str:
    """Generate a Spotify search query with track name, artist, and album.

    Args:
        track_name (str): Track name.
        artist (str): Artist name.
        track_ (BeatportTrack): Track dictionary.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: Search query string.

    """
    # Search with Title, Mix, Artist, Release / Album, w/o  Label
    if not silent:
        logger.info(
            f"[+]\tSearching for track: {track_name}"
            f" by {artist} on {track_.release} album"
        )
    return f'track:"{track_name}" artist:"{artist}" album:"{track_.release}"'


def query_track(
    track_name: str, artist: str, track_: BeatportTrack, silent: bool = silent_search
) -> str:
    """Generate a Spotify search query with track name and artist.

    Args:
        track_name (str): Track name.
        artist (str): Artist name.
        track_ (BeatportTrack): Track dictionary.
        silent (bool): Whether to suppress logging output.

    Returns:
        str: Search query string.

    """
    # Search with Title, Artist, w/o Release or Label
    if not silent:
        logger.info(f"\t\t[+] Searching for track: {track_name} by {artist}")
    return f'track:"{track_name}" artist:"{artist}"'


def track_in_playlist(playlist_id: str, track_id: str) -> bool:
    """Check if a track is in a playlist.

    Args:
        playlist_id (str): Playlist ID.
        track_id (str): Track ID.

    Returns:
        bool: True if track is in playlist, otherwise False.

    """
    fields = "items(track(id)),next"
    for track in get_all_tracks_in_playlist(playlist_id, fields=fields):
        if track.get("track") and track["track"].get("id") == track_id:
            return True
    return False


def add_tracks_to_playlist(playlist_id: str, track_ids: list) -> None:
    """Add tracks to a playlist.

    Args:
        playlist_id (str): Playlist ID.
        track_ids (list): List of track IDs.
    """
    if not track_ids:
        return

    spotify_ins = spotify_auth()
    position = 0 if add_at_top_playlist else None

    for i in range(0, len(track_ids), 100):
        chunk = track_ids[i : i + 100]
        spotify_ins.playlist_add_items(
            playlist_id=playlist_id, items=chunk, position=position
        )


def get_all_tracks_in_playlist(playlist_id: str, fields: str | None = None) -> list:
    """Get all tracks in a playlist.

    Args:
        playlist_id (str): Playlist ID.
        fields (str, optional): Fields to fetch from Spotify API.

    Returns:
        list: List of tracks.

    """
    spotify_ins = spotify_auth()
    playlist_tracks_pager = spotify_ins.playlist_items(
        playlist_id=playlist_id, additional_types=("track",), fields=fields
    )
    playlist_tracks = playlist_tracks_pager["items"]
    while playlist_tracks_pager.get("next"):
        playlist_tracks_pager = spotify_ins.next(playlist_tracks_pager)
        if playlist_tracks_pager is None:
            break
        playlist_tracks.extend(playlist_tracks_pager["items"])
    return playlist_tracks


def clear_playlist(playlist_id: str) -> None:
    """Clear a playlist.

    Args:
        playlist_id (str): Playlist ID.

    """
    spotify_ins = spotify_auth()
    # Fetch only track IDs
    fields = "items(track(id)),next"
    all_tracks = get_all_tracks_in_playlist(playlist_id, fields=fields)
    track_ids = [
        item["track"]["id"]
        for item in all_tracks
        if item.get("track") and item["track"].get("id")
    ]
    del all_tracks
    gc.collect()

    if not track_ids:
        return

    # Remove tracks in chunks of 100 (Spotify API limit)
    for i in range(0, len(track_ids), 100):
        chunk = track_ids[i : i + 100]
        spotify_ins.user_playlist_remove_all_occurrences_of_tracks(
            username, playlist_id, chunk
        )

    del track_ids
    gc.collect()


def parse_tracks_spotify(tracks_json: dict) -> list[BeatportTrack]:
    """Parse tracks from Spotify JSON.

    Args:
        tracks_json (dict): JSON data containing tracks.

    Returns:
        list: List of parsed tracks.

    """
    tracks = list()
    for track_item in tracks_json["tracks"]["items"]:
        track_data = {
            "title": track_item.get("name"),
            "name": track_item.get("name", ""),
            "mix": "",
            "artists": [artist["name"] for artist in track_item.get("artists", [])],
            "remixers": [],
            "release": track_item.get("album", {}).get("name", ""),
            "label": track_item.get("album", {}).get("label", ""),
            "published_date": track_item.get("album", {}).get("release_date", ""),
            "released_date": track_item.get("album", {}).get("release_date", ""),
            "duration_ms": track_item.get("duration_ms", 0),
            "genres": [],
            "bpm": 0,
            "key": "",
        }

        duration_ms = track_data["duration_ms"]
        minutes = duration_ms // 60000
        seconds = (duration_ms % 60000) // 1000
        track_data["duration"] = f"{minutes}:{seconds:02d}"

        try:
            tracks.append(BeatportTrack.model_validate(track_data))
        except Exception as e:
            logger.warning(f"Failed to parse Spotify track {track_item.get('name')}: {e}")
    return tracks


def _get_new_spotify_tracks(
    playlist: dict, df_playlist_hist: pd.DataFrame
) -> pd.DataFrame:
    # Fetch only necessary fields to save memory
    fields = "items(added_at,track(id,name,artists(name))),next"
    spotify_tracks = get_all_tracks_in_playlist(playlist["id"], fields=fields)

    if not spotify_tracks:
        logger.info(f"Playlist {playlist['name']} is empty, no tracks to sync.")
        return pd.DataFrame()

    extracted_data = []
    for item in spotify_tracks:
        track = item.get("track")
        if not track or not track.get("id"):
            continue

        added_at = item.get("added_at")
        track_id = track.get("id")
        track_name = track.get("name", "Unknown Track")
        artists = track.get("artists", [])
        artist_name = artists[0]["name"] if artists else "Unknown Artist"

        extracted_data.append(
            {
                "playlist_id": playlist["id"],
                "playlist_name": playlist["name"],
                "track_id": track_id,
                "datetime_added": (
                    pd.to_datetime(added_at).strftime("%Y-%m-%d %H:%M:%S")
                    if added_at
                    else datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                ),
                "artist_name": f"{artist_name} - {track_name}",
            }
        )

    # Clean up raw Spotify data immediately
    del spotify_tracks
    gc.collect()

    if not extracted_data:
        return pd.DataFrame()

    df_result = pd.DataFrame(extracted_data)
    del extracted_data
    gc.collect()

    new_tracks_from_spotify = df_result[
        ~df_result["track_id"].isin(df_playlist_hist["track_id"])
    ]
    del df_result
    gc.collect()
    return new_tracks_from_spotify


def sync_playlist_history(playlist: dict, digging_mode: str) -> pd.DataFrame:
    """Sync Spotify playlist tracks with local history.

    Args:
        playlist (dict): A dictionary representing the Spotify playlist,
            containing at least 'id' and 'name'.
        digging_mode (str): The digging mode, e.g., 'all' or 'playlist'.

    Returns:
        pd.DataFrame: A DataFrame containing the updated playlist history.
    """
    df_playlist_hist = _get_history_for_digging(digging_mode, playlist["id"])
    new_tracks_from_spotify = _get_new_spotify_tracks(playlist, df_playlist_hist)
    if not new_tracks_from_spotify.empty:
        logger.warning(
            f"\t[+] Adding new tracks to playlist "
            f"'{playlist['name']}' history df (missing from history): "
            f"{len(new_tracks_from_spotify)}"
        )
        append_to_hist_file(new_tracks_from_spotify)
        # Store concatenated result in temp variable for cleanup
        df_updated = pd.concat(
            [df_playlist_hist, new_tracks_from_spotify], ignore_index=True
        )
        # Clean up old reference to prevent memory leak
        del df_playlist_hist
        gc.collect()
        df_playlist_hist = df_updated
    return df_playlist_hist


def update_hist_pl_tracks(playlist: dict) -> None:
    """Update the history file for a playlist with new tracks found on Spotify."""
    from src.config import digging_mode

    df_playlist_hist = _get_history_for_digging(digging_mode, playlist["id"])
    new_tracks_from_spotify = _get_new_spotify_tracks(playlist, df_playlist_hist)
    if not new_tracks_from_spotify.empty:
        logger.warning(
            f"\t[+] Found {len(new_tracks_from_spotify)} new tracks"
            " in Spotify playlist not in history, adding to history file."
        )
        append_to_hist_file(new_tracks_from_spotify)

    del df_playlist_hist
    gc.collect()


def add_new_tracks_to_playlist_id(
    playlist_name: str,
    track_ids: list,
    silent: bool = silent_search,
) -> None:
    """Add new tracks to a playlist by ID.

    Args:
        playlist_name (str): Playlist name to be used.
        track_ids (list): List of track IDs.
        silent (bool): If true do not display searching details except errors.
    """
    persistent_playlist_name = playlist_name
    logger.info(f'[+] Identifying new tracks for playlist: "{persistent_playlist_name}"')

    playlist = {
        "name": persistent_playlist_name,
        "id": get_playlist_id(persistent_playlist_name),
    }

    if playlist["id"] is None:  # Explicitly check for None
        logger.warning(
            f'\t[!] Playlist "{playlist["name"]}" does not exist, creating it.'
        )
        new_playlist_id: str = create_playlist(cast(str, playlist["name"]))
        playlist["id"] = new_playlist_id

    assert playlist["id"] is not None

    # Pre-sync with spotify
    df_playlist_hist = sync_playlist_history(playlist, digging_mode)

    persistent_track_ids = []
    new_history_tracks = []

    for track_id in track_ids:
        if track_id is not None and track_id not in df_playlist_hist["track_id"].values:
            if not silent:
                logger.info(f"\t[+] Adding track id : {track_id}")
            persistent_track_ids.append(track_id)
            new_history_tracks.append(
                {
                    "playlist_id": playlist["id"],
                    "playlist_name": playlist["name"],
                    "track_id": track_id,
                    "datetime_added": datetime.now(tz=UTC).strftime("%Y-%m-%d %H:%M:%S"),
                    "artist_name": get_track_detail(track_id),
                }
            )

    if persistent_track_ids:
        logger.warning(
            f"\t[+] Adding new tracks to the "
            f'playlist "{playlist["name"]}": '
            f"{len(persistent_track_ids)}"
        )
        add_tracks_to_playlist(playlist["id"], persistent_track_ids)
        update_playlist_description_with_date(playlist)
        append_to_hist_file(pd.DataFrame(new_history_tracks))
    else:
        logger.info(
            f'[+] No new tracks to add to the playlist: "{persistent_playlist_name}"'
        )

    # Clean up all temporary data structures
    del df_playlist_hist, persistent_track_ids, new_history_tracks
    gc.collect()

    return


def back_up_spotify_playlist(playlist_name: str, org_playlist_id: str) -> None:
    """Back up a Spotify playlist.

    Args:
        playlist_name (str): The name of the playlist to back up to.
        org_playlist_id (str): The ID of the playlist to back up from.
    """
    logger.info(f"Backing up playlist {playlist_name}...")

    # Fetch only IDs to save memory
    fields = "items(track(id)),next"
    org_playlist_tracks = get_all_tracks_in_playlist(
        playlist_id=org_playlist_id, fields=fields
    )
    track_ids = [
        track["track"]["id"]
        for track in org_playlist_tracks
        if track.get("track") and track["track"].get("id")
    ]

    # Clean up large API response immediately
    del org_playlist_tracks
    gc.collect()

    # Add the tracks to the backup playlist
    add_new_tracks_to_playlist_id(playlist_name, track_ids)

    # Clean up track IDs list
    del track_ids
    gc.collect()


def get_track_detail(track_id: str) -> str:
    """Get track details.

    Args:
        track_id (str): Track ID.

    Returns:
        str: Track details string.

    """
    spotify_ins = spotify_auth()
    track_result = spotify_ins.track(f"spotify:track:{track_id}")
    artists_list: list[str] = [artist["name"] for artist in track_result["artists"]]
    artists_str: str = ", ".join(artists_list)

    return "{} by {}".format(track_result["name"], artists_str)


def update_playlist_description_with_date(playlist: dict) -> None:
    """Update playlist description with current date.

    Args:
        playlist (dict): Playlist dictionary.
    """
    spotify_ins = spotify_auth()
    playlist_info = spotify_ins.playlist(playlist["id"])

    current_description: str = playlist_info["description"]
    current_description = re.sub(
        r"\s*Updated on \d{4}-\d{2}-\d{2}\.*", "", current_description
    )
    current_description = re.sub(r"&#x2F;", "/", current_description)

    spotify_ins.playlist_change_details(
        playlist_id=playlist["id"],
        description=current_description
        + " Updated on {}.".format(datetime.today().strftime("%Y-%m-%d")),
    )


def get_playlist_tracks_df(
    playlist_id: str, prefixed_playlist_name: str
) -> pd.DataFrame | None:
    """Get all tracks from a playlist and return them as a DataFrame."""
    # Fetch only necessary fields
    fields = "items(added_at,track(id,uri)),next"
    all_tracks = get_all_tracks_in_playlist(playlist_id, fields=fields)

    if not all_tracks:
        logger.info(f"Playlist '{prefixed_playlist_name}' is empty.")
        return None

    tracks_with_indices = []
    for index, item in enumerate(all_tracks):
        if item and item.get("track") and item.get("track").get("id"):
            tracks_with_indices.append(
                {
                    "track_id": item["track"]["id"],
                    "added_at": item["added_at"],
                    "uri": item["track"]["uri"],
                    "position": index,
                }
            )

    # Clean up large API response
    del all_tracks
    gc.collect()

    if not tracks_with_indices:
        logger.info(f"Playlist '{prefixed_playlist_name}' has no processable tracks.")
        return None

    tracks_df = pd.DataFrame(tracks_with_indices)
    del tracks_with_indices
    gc.collect()

    tracks_df["added_at"] = pd.to_datetime(tracks_df["added_at"])
    return tracks_df.sort_values("added_at", ascending=True)


def remove_playlist_duplicates(
    playlist_id: str, tracks_df: pd.DataFrame, prefixed_playlist_name: str
) -> None:
    """Remove duplicate tracks from a playlist."""
    duplicated_df = tracks_df[tracks_df.duplicated(subset=["track_id"], keep="last")]

    if not duplicated_df.empty:
        logger.warning(
            f"Found {len(duplicated_df)} duplicates in playlist "
            f"'{prefixed_playlist_name}'."
        )

        duplicated_df = duplicated_df.sort_values("position", ascending=True)

        items_to_remove = [
            {"uri": row["uri"], "positions": [row["position"] + 1]}
            for _, row in duplicated_df.iterrows()
        ]

        spotify_ins = spotify_auth()
        removed_count = 0
        for item in items_to_remove:
            track_name = get_track_detail(item["uri"].split(":")[-1])
            logger.info(f"Removing duplicate track {track_name}, uri {item['uri']}")
            try:
                spotify_ins.playlist_remove_specific_occurrences_of_items(
                    playlist_id, [item]
                )
                # Add back because Spotify API remove all occurences
                spotify_ins.playlist_add_items(
                    playlist_id=playlist_id, items=[item["uri"]]
                )
                removed_count += 1
            except Exception as e:
                logger.error(
                    f"Failed to remove track {item['uri']} at position "
                    f"{item['positions'][0]} from playlist "
                    f"{prefixed_playlist_name}: {e}"
                )

    else:
        logger.info(f"No duplicates found in playlist '{prefixed_playlist_name}'.")


def dedup_playlists(playlist_names: list[str]) -> None:
    """Deduplicate playlists."""
    from src.config import playlist_prefix

    logger.info("Deduplicating playlists...")

    unique_playlist_names = set(playlist_names)

    for playlist_name in unique_playlist_names:
        prefixed_playlist_name = f"{playlist_prefix}{playlist_name}"
        logger.info(f"Deduplicating playlist: {prefixed_playlist_name}")

        playlist_id = get_playlist_id(prefixed_playlist_name)

        if not playlist_id:
            logger.info(f"Playlist '{prefixed_playlist_name}' not found, skipping.")
            logger.info(" ")
            continue

        try:
            tracks_df = get_playlist_tracks_df(playlist_id, prefixed_playlist_name)
            if tracks_df is not None:
                remove_playlist_duplicates(playlist_id, tracks_df, prefixed_playlist_name)
            del tracks_df
            gc.collect()
        except Exception as e:
            import traceback

            traceback.print_exc()
            logger.error(
                "FAILED to deduplicate playlist: "
                f"'{prefixed_playlist_name}' with error: {e}"
            )
        logger.info(" ")


# Annex testing tracks with known issues

track_working_mix: BeatportTrack = BeatportTrack(
    title="",
    name="The Shake",
    mix="Extended Mix",
    artists=["Ellis Moss"],
    remixers=[],
    release="The Shake",
    label="Toolroom Trax",
    published_date="2021-01-29",
    released_date="2021-01-29",
    duration="6:14",
    duration_ms=374032,
    genres=["Tech House"],
    bpm=124,
    key="G min",
)

track_not_working_mix: BeatportTrack = BeatportTrack(
    title="",
    name="Jumpin'",
    mix="Extended",
    artists=["CID", "Westend"],
    remixers=[],
    release="Jumpin'",
    label="Repopulate Mars",
    published_date="2021-02-12",
    released_date="2021-02-12",
    duration="5:04",
    duration_ms=304761,
    genres=["Tech House"],
    bpm=126,
    key="A min",
)

track_not_working_artist: BeatportTrack = BeatportTrack(
    title="",
    name="Set U Free",
    mix="Extended Mix",
    artists=["GUZ (NL)"],
    remixers=[],
    release="Set U Free (Extended Mix)",
    label="Sink or Swim",
    published_date="2021-01-29",
    released_date="2021-01-29",
    duration="4:23",
    duration_ms=263040,
    genres=["Tech House"],
    bpm=125,
    key="B maj",
)

track_special_characters: BeatportTrack = BeatportTrack(
    title="",
    name="Don't Touch The Pool",
    mix="Original Mix",
    artists=["FOVOS"],
    remixers=[],
    release="Hot Mess",
    label="Country Club Disco",
    published_date="2021-02-12",
    released_date="2021-02-12",
    duration="3:47",
    duration_ms=227302,
    genres=["Tech House"],
    bpm=128,
    key="A maj",
)

track_name_special_char_cant_space: BeatportTrack = BeatportTrack(
    title="",
    name="Don't Make Me",
    mix="Original Mix",
    artists=["Dillon Nathaniel"],
    remixers=[],
    release="Reason to Fly",
    label="Sola",
    published_date="2021-02-19",
    released_date="2021-02-19",
    duration="5:46",
    duration_ms=346666,
    genres=["Tech House"],
    bpm=126,
    key="G\u266d min",
)
