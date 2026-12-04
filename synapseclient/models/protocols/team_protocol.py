"""Protocol for the specific methods of this class that have synchronous counterparts
generated at runtime."""

from typing import TYPE_CHECKING, Any, Dict, List, Optional, Protocol

from synapseclient import Synapse

if TYPE_CHECKING:
    from synapseclient.models import (
        MembershipInvitation,
        Team,
        TeamMember,
        TeamMembershipStatus,
    )


class TeamSynchronousProtocol(Protocol):
    """
    The protocol for methods that are asynchronous but also
    have a synchronous counterpart that may also be called.
    """

    def create(self, *, synapse_client: Optional[Synapse] = None) -> "Team":
        """Creates a new team on Synapse.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            Team: The Team object.

        Example: Create a new team
            &nbsp;
            Create a new team on Synapse by storing a Team object with a name.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team(
                name="My Uniquely Named Team",
                description="A team for my project collaborators",
                can_public_join=False,
            ).create()
            ```
        """
        return self

    def delete(self, *, synapse_client: Optional[Synapse] = None) -> None:
        """Deletes a team from Synapse.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            None

        Example: Delete a team by ID
            &nbsp;
            Delete a team using its ID.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            Team(id=123456).delete()
            ```

        Example: Get and then delete a team
            &nbsp;
            If you do not have the ID of the team, you can first retrieve it from
            Synapse by name. That will populate the ID attribute in your Team object,
            at which point you can delete it.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_name(name="My Uniquely Named Team")
            team.delete()
            ```
        """
        return None

    def get(self, *, synapse_client: Optional[Synapse] = None) -> "Team":
        """
        Gets a Team from Synapse by ID or Name. If both are added to the Team instance
        it will use the ID.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Raises:
            ValueError: If the Team object has neither an id nor a name.

        Returns:
            Team: The Team object.

        Example: Get a team by ID
            &nbsp;
            Retrieve an existing team using its ID.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team(id=123456).get()
            ```

        Example: Get a team by name
            &nbsp;
            Retrieve an existing team using its name.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team(name="My Uniquely Named Team").get()
            ```
        """
        return self

    @classmethod
    def from_id(cls, id: int, *, synapse_client: Optional[Synapse] = None) -> "Team":
        """Gets Team object using its integer id.

        Arguments:
            id: The id of the team.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            Team: The Team object.

        Example: Get a team by its ID
            &nbsp;
            Retrieve an existing team using its ID.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_id(id=123456)
            ```
        """
        from synapseclient.models.team import Team

        return Team()

    @classmethod
    def from_name(
        cls, name: str, *, synapse_client: Optional[Synapse] = None
    ) -> "Team":
        """Gets Team object using its string name.

        *** You will be unable to retrieve a team by name immediately after its
        creation because the fragment service is eventually consistent. If you need
        to retrieve a team immediately following creation you should use the
        [from_id][synapseclient.models.Team.from_id] method. ***

        Arguments:
            name: The name of the team.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            Team: The Team object.

        Example: Get a team by its name
            &nbsp;
            Retrieve an existing team using its name.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_name(name="My Uniquely Named Team")
            ```
        """
        from synapseclient.models.team import Team

        return Team()

    def members(
        self, *, synapse_client: Optional[Synapse] = None
    ) -> List["TeamMember"]:
        """
        Gets the TeamMembers associated with a team given the ID field on the
        Team instance.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            List[TeamMember]: A List of TeamMember objects.

        Example: List the members of a team
            &nbsp;
            List the current members of a team.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_id(id=123456)
            for member in team.members():
                print(f"{member.member.user_name} (admin: {member.is_admin})")
            ```
        """
        from synapseclient.models.team import TeamMember

        return [TeamMember()]

    def invite(
        self,
        user: str,
        message: str,
        force: bool = True,
        return_entities: bool = False,
        *,
        synapse_client: Optional[Synapse] = None,
    ) -> "dict[str, Any] | MembershipInvitation | None":
        """Invites a user to a team given the ID field on the Team instance.

        Arguments:
            user: The username or ID of the user to invite.
            message: The message to send.
            force: If True, cancels the user's open invitations to this team and
                sends a new one. If False, sends nothing when the user already has
                an open invitation. Existing members are never invited, whatever
                this is set to. Invitations sent by email can't be matched to a
                user ID, because Synapse doesn't return other users' email
                addresses. So an earlier email invitation to the same person is
                not detected: with `force=False` a second invitation is sent, and
                with `force=True` the email invitation is not cancelled.
                Defaults to True.
            return_entities: If True, return the sent invitation as a
                `MembershipInvitation` object instead of a dictionary. Defaults to
                False for backwards compatibility. The object-returning shape will
                become the default in v5.0.0, at which point this parameter will be
                removed.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            If `return_entities` is False (default): the invitation that was sent as
            a dictionary, or None if an invite was not sent.

            If `return_entities` is True: the `MembershipInvitation` that was sent, or
            None if an invite was not sent.

        Example: Invite a user to a team
            &nbsp;
            Send an invitation for a user to join a team.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_id(id=123456)
            invitation = team.invite(
                user="my_username",
                message="Please join my team!",
                return_entities=True,
            )
            if invitation:
                print(f"Sent invitation {invitation.id}")
            ```
        """
        return None

    def open_invitations(
        self, *, synapse_client: Optional[Synapse] = None
    ) -> List[Dict[str, str]]:
        """Gets all open invitations for a team given the ID field on the Team instance.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            List[dict]: A list of invitations.

        Example: List the open invitations for a team
            &nbsp;
            List all pending invitations for a team.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_id(id=123456)
            open_invitations = team.open_invitations()
            ```
        """
        return list({})

    @staticmethod
    def delete_invitation(
        invitation_id: str, *, synapse_client: Optional[Synapse] = None
    ) -> None:
        """Deletes an open invitation to a team. Note: The client must be an
        administrator of the Team referenced by the invitation, or the invitee,
        to make this request.

        Arguments:
            invitation_id: The ID of the invitation to delete. This can be found
                on the invitations returned by
                [open_invitations][synapseclient.models.Team.open_invitations].
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            None

        Example: Delete an open invitation to a team
            &nbsp;
            Cancel a pending invitation to a team.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            team = Team.from_id(id=123456)
            open_invitations = team.open_invitations()
            if not open_invitations:
                print("No open invitations to delete.")
            else:
                # Delete the first open invitation
                Team.delete_invitation(invitation_id=open_invitations[0]["id"])
            ```
        """
        return None

    def get_user_membership_status(
        self,
        user_id: str,
        *,
        synapse_client: Optional[Synapse] = None,
    ) -> "TeamMembershipStatus":
        """Retrieve a user's Team Membership Status bundle.

        <https://rest-docs.synapse.org/rest/GET/team/id/member/principalId/membershipStatus.html>

        Arguments:
            user_id: The ID of the user whose membership status is being queried.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            TeamMembershipStatus object

        Example: Check if a user is a member of a team
            &nbsp;
            This example shows how to check a user's membership status in a team.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            # Get a team by ID
            team = Team.from_id(id=123456)

            # Check membership status for a specific user
            user_id = "3350396"  # Replace with actual user ID
            status = team.get_user_membership_status(user_id)

            print(f"User ID: {status.user_id}")
            print(f"Is member: {status.is_member}")
            print(f"Can join: {status.can_join}")
            print(f"Has open invitation: {status.has_open_invitation}")
            print(f"Has open request: {status.has_open_request}")
            print(f"Membership approval required: {status.membership_approval_required}")
            ```
        """
        from synapseclient.models.team import TeamMembershipStatus

        return TeamMembershipStatus().fill_from_dict({})
